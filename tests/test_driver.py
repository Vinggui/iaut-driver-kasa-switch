import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import grpc
from kasa.device_type import DeviceType
from kasa.exceptions import KasaException

from iaut.driver.v1 import driver_pb2 as pb
from iaut.driver.v1 import driver_pb2_grpc as rpc
from iaut_kasa.driver import Config, KasaDriver, make_device

from fakes import FakeDevice


class ConfigTests(unittest.TestCase):
    def test_validate_configuration_without_echoing_passwords(self):
        for config in (
            {"username": "user"},
            {"password": "secret"},
            {"target": "invalid"},
            {"hosts": "192.0.2.1,invalid"},
            {"poll_interval": "0"},
            {"discovery_interval": "4"},
            {"unexpected": "secret"},
        ):
            with self.subTest(config=list(config)), self.assertRaises(ValueError) as error:
                Config.parse(config)
            self.assertNotIn("secret", str(error.exception))
        config = Config.parse({"hosts": "192.0.2.1, 192.0.2.2", "username": "user", "password": "secret"})
        self.assertEqual(config.hosts, ("192.0.2.1", "192.0.2.2"))
        self.assertIsNotNone(config.credentials)

    def test_strip_outlets_do_not_share_parent_mac_identifier(self):
        parent = FakeDevice("strip", device_type=DeviceType.Strip)
        first = FakeDevice("socket-1", device_type=DeviceType.StripSocket)
        second = FakeDevice("socket-2", device_type=DeviceType.StripSocket)
        _, one = make_device(first, parent)
        _, two = make_device(second, parent)
        self.assertNotEqual(one.id, two.id)
        self.assertEqual([identifier.type for identifier in one.identifiers], ["id:kasa"])
        self.assertEqual([identifier.type for identifier in two.identifiers], ["id:kasa"])
        _, single = make_device(FakeDevice(), FakeDevice())
        self.assertNotIn("mac", [identifier.type for identifier in single.identifiers])
        plug = FakeDevice()
        _, single = make_device(plug, plug)
        self.assertIn("mac", [identifier.type for identifier in single.identifiers])


class DriverTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.driver = KasaDriver()
        self.device = FakeDevice()
        self.patch = patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={self.device.host: self.device}))
        self.patch.start()
        self.addCleanup(self.patch.stop)
        self.addAsyncCleanup(self.driver.close)
        response = await self.driver.Init(pb.InitRequest(kernel_api_version="v1"), None)
        self.assertTrue(response.ok)
        await asyncio.wait_for(self.driver.initial_scan.wait(), 2)

    async def test_discovery_state_events_and_commands(self):
        response = await self.driver.Discover(pb.DiscoverRequest(), None)
        self.assertEqual(len(response.devices), 1)
        device = response.devices[0]
        self.assertEqual(device.outputs[0].value, "off")
        self.assertEqual(device.outputs[0].ai_security_level, pb.IO.AI_SECURITY_LEVEL_MEDIUM)
        stream = self.driver.Subscribe(pb.SubscribeRequest(), None)
        added = await anext(stream)
        snapshot = await anext(stream)
        self.assertEqual(added.kind, pb.Event.KIND_DEVICE_ADDED)
        self.assertEqual(snapshot.value, "off")
        reply = await self.driver.Command(pb.CommandRequest(command_id="c", device_id=device.id, io_id="switch", value="on"), None)
        self.assertEqual(reply.status, pb.CommandResponse.STATUS_DONE)
        self.assertEqual(reply.command_id, "c")
        changed = await asyncio.wait_for(anext(stream), 1)
        self.assertEqual((changed.device_id, changed.io_id, changed.value), (device.id, "switch", "on"))
        await stream.aclose()
        self.assertEqual(self.device.calls, ["on"])
        self.device.is_on = False
        self.driver._apply_parent(self.device)
        self.assertEqual(self.driver.records[device.id].message.outputs[0].value, "off")

    async def test_invalid_commands_and_communication_failures(self):
        key = next(iter(self.driver.records))
        for device, io, value in [("missing", "switch", "on"), (key, "bad", "on"), (key, "switch", "invalid")]:
            response = await self.driver.Command(pb.CommandRequest(command_id="c", device_id=device, io_id=io, value=value), None)
            self.assertEqual(response.status, pb.CommandResponse.STATUS_FAILED)
            self.assertTrue(response.error)
        self.assertEqual(self.device.calls, [])
        self.device.update_error = KasaException("private details")
        response = await self.driver.Command(pb.CommandRequest(device_id=key, io_id="switch", value="on"), None)
        self.assertEqual(response.status, pb.CommandResponse.STATUS_FAILED)
        self.assertNotIn("private details", response.error)
        self.assertEqual(self.device.calls, [])

    async def test_identity_change_and_unconfirmed_command_fail(self):
        key = next(iter(self.driver.records))
        self.device.device_id = "different-device"
        response = await self.driver.Command(pb.CommandRequest(device_id=key, io_id="switch", value="on"), None)
        self.assertEqual(response.status, pb.CommandResponse.STATUS_FAILED)
        self.assertEqual(self.device.calls, [])
        self.device.device_id = "plug-1"
        self.device.apply_command = False
        response = await self.driver.Command(pb.CommandRequest(device_id=key, io_id="switch", value="on"), None)
        self.assertEqual(response.status, pb.CommandResponse.STATUS_FAILED)
        self.assertIn("did not report", response.error)

    async def test_new_devices_arriving_after_snapshot_are_reported(self):
        stream = self.driver.Subscribe(pb.SubscribeRequest(), None)
        await anext(stream)
        await anext(stream)
        new = FakeDevice("plug-2", host="192.0.2.20")
        self.driver._apply_parent(new)
        event = await asyncio.wait_for(anext(stream), 1)
        self.assertEqual(event.kind, pb.Event.KIND_DEVICE_ADDED)
        self.assertEqual(event.device.name, "plug-2")
        await stream.aclose()

    async def test_known_host_returning_none_is_reported_not_crashed(self):
        self.driver.config = Config.parse({"hosts": "192.0.2.20"})
        with patch("iaut_kasa.driver.Discover.discover_single", new=AsyncMock(return_value=None)):
            await self.driver._scan()
        self.assertIn("could not", self.driver.failure)
        self.assertFalse(self.driver.fatal)

    async def test_device_moving_to_new_ip_replaces_old_connection(self):
        original_key = next(iter(self.driver.records))
        moved = FakeDevice("plug-1", host="192.0.2.99")
        with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={moved.host: moved})):
            await self.driver._scan()
        self.assertTrue(self.device.disconnected)
        self.assertEqual(list(self.driver.records), [original_key])
        self.assertEqual(self.driver.records[original_key].parent.host, "192.0.2.99")
        self.assertNotIn(self.device.host, self.driver.parents)
        result = await self.driver.Command(pb.CommandRequest(device_id=original_key, io_id="switch", value="on"), None)
        self.assertEqual(result.status, pb.CommandResponse.STATUS_DONE)
        self.assertEqual(moved.calls, ["on"])
        self.assertEqual(self.device.calls, [])

    async def test_rediscovery_replaces_broken_connection_at_same_host(self):
        key = next(iter(self.driver.records))
        self.device.update_error = KasaException("old session failed")
        replacement = FakeDevice()
        with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={replacement.host: replacement})):
            await self.driver._scan()
        self.assertTrue(self.device.disconnected)
        self.assertFalse(replacement.disconnected)
        self.assertIs(self.driver.records[key].parent, replacement)
        result = await self.driver.Command(pb.CommandRequest(device_id=key, io_id="switch", value="on"), None)
        self.assertEqual(result.status, pb.CommandResponse.STATUS_DONE)
        self.assertEqual(replacement.calls, ["on"])

    async def test_failed_rediscovery_preserves_last_known_device(self):
        key = next(iter(self.driver.records))
        self.device.update_error = KasaException("old session failed")
        replacement = FakeDevice()
        replacement.update_error = KasaException("new session failed")
        with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={replacement.host: replacement})):
            await self.driver._scan()
        self.assertIs(self.driver.records[key].parent, self.device)
        self.assertFalse(self.device.disconnected)
        self.assertTrue(replacement.disconnected)
        self.assertTrue(self.driver.failure)

    async def test_changed_device_at_same_host_cannot_receive_old_device_command(self):
        old_key = next(iter(self.driver.records))
        self.device.device_id = "new-device"
        result = await self.driver.Command(pb.CommandRequest(device_id=old_key, io_id="switch", value="on"), None)
        self.assertEqual(result.status, pb.CommandResponse.STATUS_FAILED)
        self.driver._apply_parent(self.device)
        self.assertNotIn(old_key, self.driver.records)
        self.assertEqual(self.device.calls, [])

    async def test_multi_switch_children_are_independent(self):
        parent = FakeDevice("multi-switch", host="192.0.2.30", device_type=DeviceType.WallSwitch)
        left = FakeDevice("left", device_type=DeviceType.WallSwitch)
        right = FakeDevice("right", device_type=DeviceType.WallSwitch)
        parent.children = [left, right]
        self.driver._apply_parent(parent)
        self.assertNotIn(make_device(parent, parent)[1].id, self.driver.records)
        key = make_device(left, parent)[1].id
        response = await self.driver.Command(pb.CommandRequest(device_id=key, io_id="switch", value="on"), None)
        self.assertEqual(response.status, pb.CommandResponse.STATUS_DONE)
        self.assertEqual(left.calls, ["on"])
        self.assertEqual(right.calls, [])
        self.assertEqual(parent.calls, [])

    async def test_shutdown_disconnects_before_acknowledgement(self):
        response = await self.driver.Shutdown(pb.ShutdownRequest(), None)
        self.assertTrue(response.ok)
        self.assertTrue(self.device.disconnected)
        self.assertTrue(self.driver.stopped.is_set())

    async def test_poll_reports_physical_changes(self):
        stream = self.driver.Subscribe(pb.SubscribeRequest(), None)
        await anext(stream)
        await anext(stream)
        self.driver.config = Config.parse({"poll_interval": "2"})
        task = asyncio.create_task(self.driver._poll_loop())
        try:
            self.device.is_on = True
            event = await asyncio.wait_for(anext(stream), 3)
            self.assertEqual((event.kind, event.value), (pb.Event.KIND_STATE, "on"))
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await stream.aclose()

    async def test_discovery_failure_is_reported_and_recovery_clears_it(self):
        with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(side_effect=KasaException("private"))):
            await self.driver._scan()
        health = await self.driver.Health(pb.HealthRequest(), None)
        self.assertIn("discovery failed", health.detail)
        self.assertNotIn("private", health.detail)
        await self.driver._scan()
        self.assertEqual(self.driver.failure, "")


class GrpcTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_grpc_socket_and_late_subscriber(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "driver.sock")
            server = grpc.aio.server()
            driver = KasaDriver()
            rpc.add_DriverServicer_to_server(driver, server)
            self.assertNotEqual(server.add_insecure_port(f"unix:{path}"), 0)
            await server.start()
            device = FakeDevice()
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={device.host: device})):
                    async with grpc.aio.insecure_channel(f"unix:{path}") as channel:
                        client = rpc.DriverStub(channel)
                        init = await client.Init(pb.InitRequest(kernel_api_version="v1"))
                        self.assertTrue(init.ok)
                        found = await client.Discover(pb.DiscoverRequest(), timeout=3)
                        self.assertEqual(len(found.devices), 1)
                        response = await client.Command(pb.CommandRequest(command_id="a", device_id=found.devices[0].id, io_id="switch", value="on"))
                        self.assertEqual(response.status, pb.CommandResponse.STATUS_DONE)
                        stream = client.Subscribe(pb.SubscribeRequest())
                        await stream.read()
                        state = await asyncio.wait_for(stream.read(), 2)
                        self.assertEqual((state.kind, state.value), (pb.Event.KIND_STATE, "on"))
                        stream.cancel()
                        self.assertTrue((await client.Shutdown(pb.ShutdownRequest())).ok)
            finally:
                await server.stop(0)
                await driver.close()
