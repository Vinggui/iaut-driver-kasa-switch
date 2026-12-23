import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import grpc
from google.protobuf.struct_pb2 import Struct
from kasa.device_type import DeviceType
from kasa.exceptions import KasaException

from iaut.driver.v1 import driver_pb2 as pb
from iaut.driver.v1 import driver_pb2_grpc as rpc
from iaut_kasa.driver import Config, KasaDriver, make_device

from fakes import FakeDevice


class ConfigTests(unittest.TestCase):
    def test_power_security_distinguishes_lights_from_outlets(self):
        for device_type, expected in (
            (DeviceType.WallSwitch, pb.IO.AI_SECURITY_LEVEL_LOW),
            (DeviceType.Dimmer, pb.IO.AI_SECURITY_LEVEL_LOW),
            (DeviceType.Plug, pb.IO.AI_SECURITY_LEVEL_MEDIUM),
            (DeviceType.StripSocket, pb.IO.AI_SECURITY_LEVEL_MEDIUM),
        ):
            with self.subTest(device_type=device_type):
                device = FakeDevice(device_type=device_type)
                _, message = make_device(device, device)
                self.assertEqual(message.outputs[0].ai_security_level, expected)

    def test_dimmer_brightness_is_opt_in(self):
        dimmer = FakeDevice(device_type=DeviceType.Dimmer)
        dimmer.is_on = True
        self.assertFalse(Config.parse({}).dimming)
        self.assertTrue(Config.parse({"dimming": "true"}).dimming)
        with self.assertRaises(ValueError):
            Config.parse({"dimming": "maybe"})
        _, disabled = make_device(dimmer, dimmer, False)
        self.assertEqual([io.id for io in disabled.inputs], ["switch"])
        _, enabled = make_device(dimmer, dimmer, True)
        brightness = next(io for io in enabled.inputs if io.id == "brightness")
        self.assertEqual((brightness.type, brightness.value, list(brightness.ranges)),
                         (pb.IO.TYPE_SLIDER, "50", ["0", "100", "1"]))
        self.assertEqual(next(io for io in enabled.outputs if io.id == "brightness").ai_security_level,
                         pb.IO.AI_SECURITY_LEVEL_MEDIUM)
        dimmer.features.clear()
        _, unsupported = make_device(dimmer, dimmer, True)
        self.assertEqual([io.id for io in unsupported.outputs], ["switch"])
        failing = FakeDevice(device_type=DeviceType.Dimmer)
        failing.features["brightness"].attribute_getter = "missing_property"
        _, unavailable = make_device(failing, failing, True)
        self.assertEqual([io.id for io in unavailable.outputs], ["switch"])
        plug = FakeDevice()
        plug.features = FakeDevice(device_type=DeviceType.Dimmer).features
        _, unsupported = make_device(plug, plug, True)
        self.assertEqual([io.id for io in unsupported.outputs], ["switch"])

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

    def test_ip_ranges_validate_and_expand_with_deduplication(self):
        config = Config.parse({"ranges": "192.0.2.0/30, 192.0.2.2-192.0.2.4, 192.0.2.6/31, 192.0.2.8/32",
                               "broadcast": "false"})
        self.assertEqual(config.range_hosts, ("192.0.2.1", "192.0.2.2", "192.0.2.3", "192.0.2.4",
                                              "192.0.2.6", "192.0.2.7", "192.0.2.8"))
        self.assertFalse(config.broadcast)
        self.assertEqual(len(Config.parse({"ranges": "192.168.0.0-192.168.3.255"}).range_hosts), 1024)
        for ranges in ("192.168.0.0/8", "192.168.0.0-192.168.4.0", "192.168.1.5-192.168.1.4",
                       "192.168.1.0/33", "2001:db8::/32", "192.0.2.1-invalid"):
            with self.subTest(ranges=ranges), self.assertRaises(ValueError):
                Config.parse({"ranges": ranges})
        with self.assertRaises(ValueError):
            Config.parse({"broadcast": "maybe"})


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

    async def test_dimmer_commands_and_state_events(self):
        self.driver.config = Config.parse({"dimming": "true"})
        dimmer = FakeDevice("dimmer", host="192.0.2.20", device_type=DeviceType.Dimmer)
        self.driver._apply_parent(dimmer)
        key = make_device(dimmer, dimmer)[1].id
        stream = self.driver.Subscribe(pb.SubscribeRequest(), None)
        for _ in range(5):
            await asyncio.wait_for(anext(stream), 1)
        for value in ("-1", "101", "1.5", "", " 50", "+50"):
            reply = await self.driver.Command(pb.CommandRequest(device_id=key, io_id="brightness", value=value), None)
            self.assertEqual(reply.status, pb.CommandResponse.STATUS_FAILED, value)
        self.assertEqual(dimmer.calls, [])
        reply = await self.driver.Command(pb.CommandRequest(device_id=key, io_id="brightness", value="45"), None)
        self.assertEqual(reply.status, pb.CommandResponse.STATUS_DONE, reply.error)
        events = [await asyncio.wait_for(anext(stream), 1) for _ in range(2)]
        self.assertEqual({(event.io_id, event.value) for event in events}, {("switch", "on"), ("brightness", "45")})
        self.assertEqual(dimmer.calls, [("brightness", 45)])
        dimmer.brightness = 75
        self.driver._apply_parent(dimmer)
        event = await asyncio.wait_for(anext(stream), 1)
        self.assertEqual((event.io_id, event.value), ("brightness", "75"))
        reply = await self.driver.Command(pb.CommandRequest(device_id=key, io_id="brightness", value="0"), None)
        self.assertEqual(reply.status, pb.CommandResponse.STATUS_DONE, reply.error)
        events = [await asyncio.wait_for(anext(stream), 1) for _ in range(2)]
        self.assertEqual({(event.io_id, event.value) for event in events}, {("switch", "off"), ("brightness", "0")})
        await stream.aclose()

    async def test_dimmer_turns_on_if_brightness_feature_only_sets_level(self):
        self.driver.config = Config.parse({"dimming": "true"})
        dimmer = FakeDevice("dimmer", host="192.0.2.20", device_type=DeviceType.Dimmer)
        dimmer.brightness_turns_on = False
        self.driver._apply_parent(dimmer)
        key = make_device(dimmer, dimmer)[1].id
        result = await self.driver.Command(pb.CommandRequest(device_id=key, io_id="brightness", value="30"), None)
        self.assertEqual(result.status, pb.CommandResponse.STATUS_DONE, result.error)
        self.assertEqual(dimmer.calls, [("brightness", 30), "on"])
        values = {io.id: io.value for io in self.driver.records[key].message.outputs}
        self.assertEqual(values, {"switch": "on", "brightness": "30"})

    async def test_dimmer_rejects_unconfirmed_and_changed_device_commands(self):
        self.driver.config = Config.parse({"dimming": "true"})
        dimmer = FakeDevice("dimmer", host="192.0.2.20", device_type=DeviceType.Dimmer)
        self.driver._apply_parent(dimmer)
        key = make_device(dimmer, dimmer)[1].id
        dimmer.device_id = "different-dimmer"
        result = await self.driver.Command(pb.CommandRequest(device_id=key, io_id="brightness", value="30"), None)
        self.assertEqual(result.status, pb.CommandResponse.STATUS_FAILED)
        self.assertEqual(dimmer.calls, [])
        dimmer.device_id = "dimmer"
        dimmer.apply_command = False
        result = await self.driver.Command(pb.CommandRequest(device_id=key, io_id="brightness", value="30"), None)
        self.assertEqual(result.status, pb.CommandResponse.STATUS_FAILED)
        self.assertIn("did not report", result.error)

    async def test_dimmer_configuration_republishes_existing_device(self):
        with tempfile.TemporaryDirectory() as directory:
            driver = KasaDriver()
            dimmer = FakeDevice("dimmer", device_type=DeviceType.Dimmer)
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={dimmer.host: dimmer})):
                    request = pb.InitRequest(kernel_api_version="v1", database_path=str(Path(directory) / "driver.sqlite3"))
                    self.assertTrue((await driver.Init(request, None)).ok)
                    await asyncio.wait_for(driver.initial_scan.wait(), 2)
                    stream = driver.Subscribe(pb.SubscribeRequest(), None)
                    await anext(stream)
                    await anext(stream)
                    values = Struct()
                    values.update({"dimming": True})
                    self.assertTrue((await driver.ApplyConfiguration(pb.ApplyConfigurationRequest(values=values), None)).ok)
                    enabled = await asyncio.wait_for(anext(stream), 1)
                    self.assertEqual(enabled.kind, pb.Event.KIND_DEVICE_ADDED)
                    self.assertIn("brightness", [io.id for io in enabled.device.outputs])
                    values.update({"dimming": False})
                    self.assertTrue((await driver.ApplyConfiguration(pb.ApplyConfigurationRequest(values=values), None)).ok)
                    disabled = await asyncio.wait_for(anext(stream), 1)
                    self.assertEqual(disabled.kind, pb.Event.KIND_DEVICE_ADDED)
                    self.assertNotIn("brightness", [io.id for io in disabled.device.outputs])
                    reply = await driver.Command(pb.CommandRequest(device_id=enabled.device.id, io_id="brightness", value="50"), None)
                    self.assertEqual(reply.status, pb.CommandResponse.STATUS_FAILED)
                    self.assertEqual(dimmer.calls, [])
                    await stream.aclose()
            finally:
                await driver.close()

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

    async def test_direct_ranges_are_sequential_and_publish_before_scan_finishes(self):
        self.driver.config = Config.parse({"broadcast": "false", "hosts": "192.0.2.10",
                                           "ranges": "192.0.2.9-192.0.2.12"})
        new = FakeDevice("range-device", host="192.0.2.11")
        waiting, release = asyncio.Event(), asyncio.Event()
        calls = []

        async def discover(host, **kwargs):
            calls.append(host)
            if host == "192.0.2.9":
                raise asyncio.TimeoutError()
            if host == "192.0.2.11":
                return new
            if host == "192.0.2.12":
                waiting.set()
                await release.wait()
                return None
            return self.device

        broadcast = self.patch.new
        before = broadcast.await_count
        with patch("iaut_kasa.driver.Discover.discover_single", side_effect=discover):
            task = asyncio.create_task(self.driver._scan())
            try:
                await asyncio.wait_for(waiting.wait(), 2)
                self.assertEqual(calls, ["192.0.2.10", "192.0.2.9", "192.0.2.11", "192.0.2.12"])
                self.assertIn(make_device(new, new)[1].id, self.driver.records)
                self.assertEqual(self.driver.failure, "")
                self.assertEqual(broadcast.await_count, before)
            finally:
                release.set()
                await task

    async def test_range_skips_addresses_already_found_by_broadcast(self):
        self.driver.config = Config.parse({"hosts": "192.0.2.10", "ranges": "192.0.2.10-192.0.2.12"})
        single = AsyncMock(return_value=None)
        with patch("iaut_kasa.driver.Discover.discover_single", new=single):
            await self.driver._scan()
        self.assertEqual([call.args[0] for call in single.await_args_list], ["192.0.2.11", "192.0.2.12"])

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
        discovered = await self.driver.Discover(pb.DiscoverRequest(), None)
        child_keys = {make_device(child, parent)[1].id for child in (left, right)}
        children = [device for device in discovered.devices if device.id in child_keys]
        self.assertEqual(len(children), 2)
        self.assertTrue(all(device.outputs[0].ai_security_level == pb.IO.AI_SECURITY_LEVEL_LOW
                            for device in children))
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


class DiscoveryCacheTests(unittest.IsolatedAsyncioTestCase):
    async def test_restart_uses_verified_cache_before_broadcast_and_refreshes_state(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "driver.sqlite3")
            original = FakeDevice()
            first = KasaDriver()
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={original.host: original})):
                    self.assertTrue((await first.Init(pb.InitRequest(kernel_api_version="v1", database_path=path), None)).ok)
                    await asyncio.wait_for(first.initial_scan.wait(), 2)
            finally:
                await first.close()

            restarted = KasaDriver()
            current = FakeDevice()
            current.is_on = True
            broadcast_started, release = asyncio.Event(), asyncio.Event()

            async def broadcast(**kwargs):
                broadcast_started.set()
                await release.wait()
                return {}

            direct = AsyncMock(return_value=current)
            try:
                with patch("iaut_kasa.driver.Discover.discover", side_effect=broadcast), \
                     patch("iaut_kasa.driver.Discover.discover_single", new=direct):
                    self.assertTrue((await restarted.Init(pb.InitRequest(kernel_api_version="v1", database_path=path), None)).ok)
                    await asyncio.wait_for(broadcast_started.wait(), 2)
                    found = await asyncio.wait_for(restarted.Discover(pb.DiscoverRequest(), None), 1)
                    self.assertEqual([(device.address, device.outputs[0].value) for device in found.devices],
                                     [(current.host, "on")])
                    self.assertEqual(direct.await_args.args[0], current.host)
            finally:
                release.set()
                await restarted.close()

    async def test_changed_address_identity_is_rejected_then_normal_discovery_updates_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "driver.sqlite3")
            original = FakeDevice()
            first = KasaDriver()
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={original.host: original})):
                    self.assertTrue((await first.Init(pb.InitRequest(kernel_api_version="v1", database_path=path), None)).ok)
                    await asyncio.wait_for(first.initial_scan.wait(), 2)
            finally:
                await first.close()

            replacement = FakeDevice("different-device")
            moved = FakeDevice("plug-1", host="192.0.2.99")
            broadcast_started, release = asyncio.Event(), asyncio.Event()

            async def broadcast(**kwargs):
                broadcast_started.set()
                await release.wait()
                return {moved.host: moved, replacement.host: replacement}

            restarted = KasaDriver()
            try:
                with patch("iaut_kasa.driver.Discover.discover", side_effect=broadcast), \
                     patch("iaut_kasa.driver.Discover.discover_single", new=AsyncMock(return_value=replacement)):
                    self.assertTrue((await restarted.Init(pb.InitRequest(kernel_api_version="v1", database_path=path), None)).ok)
                    await asyncio.wait_for(broadcast_started.wait(), 2)
                    self.assertTrue(replacement.disconnected)
                    self.assertEqual(restarted.records, {})
                    replacement.disconnected = False
                    release.set()
                    await asyncio.wait_for(restarted.initial_scan.wait(), 2)
                    self.assertEqual({record.identity: record.parent.host for record in restarted.records.values()},
                                     {"plug-1": moved.host, "different-device": replacement.host})
                    self.assertEqual(dict(restarted.database.execute("SELECT identity, host FROM kasa_devices")),
                                     {"plug-1": moved.host, "different-device": replacement.host})
            finally:
                release.set()
                await restarted.close()

    async def test_unreachable_cached_address_falls_back_to_configured_range(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "driver.sqlite3")
            original = FakeDevice()
            first = KasaDriver()
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={original.host: original})):
                    self.assertTrue((await first.Init(pb.InitRequest(kernel_api_version="v1", database_path=path), None)).ok)
                    await asyncio.wait_for(first.initial_scan.wait(), 2)
            finally:
                await first.close()
            moved = FakeDevice(host="192.0.2.11")
            direct = AsyncMock(side_effect=[asyncio.TimeoutError(), moved])
            restarted = KasaDriver()
            try:
                with patch("iaut_kasa.driver.Discover.discover_single", new=direct):
                    request = pb.InitRequest(kernel_api_version="v1", database_path=path,
                                             config={"broadcast": "false", "ranges": "192.0.2.11/32"})
                    self.assertTrue((await restarted.Init(request, None)).ok)
                    await asyncio.wait_for(restarted.initial_scan.wait(), 2)
                    self.assertEqual([call.args[0] for call in direct.await_args_list], [original.host, moved.host])
                    self.assertEqual(next(iter(restarted.records.values())).parent.host, moved.host)
            finally:
                await restarted.close()

    async def test_cached_strip_outlets_share_one_probe_and_restore_independent_states(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "driver.sqlite3")
            strip = FakeDevice("strip", device_type=DeviceType.Strip)
            strip.children = [FakeDevice("outlet-1", device_type=DeviceType.StripSocket),
                              FakeDevice("outlet-2", device_type=DeviceType.StripSocket)]
            first = KasaDriver()
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={strip.host: strip})):
                    self.assertTrue((await first.Init(pb.InitRequest(kernel_api_version="v1", database_path=path), None)).ok)
                    await asyncio.wait_for(first.initial_scan.wait(), 2)
            finally:
                await first.close()

            restored = FakeDevice("strip", device_type=DeviceType.Strip)
            restored.children = [FakeDevice("outlet-1", device_type=DeviceType.StripSocket),
                                 FakeDevice("outlet-2", device_type=DeviceType.StripSocket)]
            restored.children[1].is_on = True
            direct = AsyncMock(return_value=restored)
            restarted = KasaDriver()
            try:
                with patch("iaut_kasa.driver.Discover.discover_single", new=direct):
                    request = pb.InitRequest(kernel_api_version="v1", database_path=path, config={"broadcast": "false"})
                    self.assertTrue((await restarted.Init(request, None)).ok)
                    await asyncio.wait_for(restarted.initial_scan.wait(), 2)
                    self.assertEqual(direct.await_count, 1)
                    self.assertEqual({record.identity: record.message.outputs[0].value
                                      for record in restarted.records.values()},
                                     {"outlet-1": "off", "outlet-2": "on"})
            finally:
                await restarted.close()

    async def test_cache_write_failure_is_reported_without_losing_device(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "driver.sqlite3")
            driver = KasaDriver()
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={})):
                    self.assertTrue((await driver.Init(pb.InitRequest(kernel_api_version="v1", database_path=path), None)).ok)
                    await asyncio.wait_for(driver.initial_scan.wait(), 2)
                driver.database.execute("PRAGMA query_only=ON")
                device = FakeDevice()
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={device.host: device})):
                    await driver._scan()
                self.assertEqual(len(driver.records), 1)
                self.assertIn("could not save", driver.failure)
            finally:
                await driver.close()


class GrpcTests(unittest.IsolatedAsyncioTestCase):
    async def test_login_change_reconnects_existing_devices(self):
        with tempfile.TemporaryDirectory() as directory:
            driver = KasaDriver()
            old = FakeDevice()
            new = FakeDevice()
            seen = []

            async def discover(**kwargs):
                seen.append(kwargs["credentials"])
                return {old.host: old if len(seen) == 1 else new}

            try:
                with patch("iaut_kasa.driver.Discover.discover", side_effect=discover), \
                     patch("iaut_kasa.driver.Discover.discover_single", new=AsyncMock(return_value=new)) as direct:
                    request = pb.InitRequest(kernel_api_version="v1", database_path=str(Path(directory) / "driver.sqlite3"))
                    self.assertTrue((await driver.Init(request, None)).ok)
                    await asyncio.wait_for(driver.initial_scan.wait(), 2)
                    stream = driver.Subscribe(pb.SubscribeRequest(), None)
                    await anext(stream)
                    await anext(stream)
                    values = Struct()
                    values.update({"username": "user@example.test", "password": "test-secret"})
                    self.assertTrue((await driver.ApplyConfiguration(pb.ApplyConfigurationRequest(values=values), None)).ok)
                    removed = await asyncio.wait_for(anext(stream), 2)
                    added = await asyncio.wait_for(anext(stream), 2)
                    self.assertEqual((removed.kind, added.kind), (pb.Event.KIND_DEVICE_REMOVED, pb.Event.KIND_DEVICE_ADDED))
                    self.assertTrue(old.disconnected)
                    self.assertIs(next(iter(driver.records.values())).parent, new)
                    self.assertIsNone(seen[0])
                    self.assertEqual(direct.call_args.kwargs["credentials"].username, "user@example.test")
                    self.assertEqual(direct.call_args.kwargs["credentials"].password, "test-secret")
                    await stream.aclose()
            finally:
                await driver.close()

    async def test_login_change_discards_inflight_discovery(self):
        with tempfile.TemporaryDirectory() as directory:
            driver = KasaDriver()
            old = FakeDevice()
            new = FakeDevice()
            started, release = asyncio.Event(), asyncio.Event()
            calls = 0

            async def discover(**kwargs):
                nonlocal calls
                calls += 1
                if calls == 1:
                    started.set()
                    await release.wait()
                    return {old.host: old}
                return {new.host: new}

            try:
                with patch("iaut_kasa.driver.Discover.discover", side_effect=discover):
                    request = pb.InitRequest(kernel_api_version="v1", database_path=str(Path(directory) / "driver.sqlite3"))
                    self.assertTrue((await driver.Init(request, None)).ok)
                    await asyncio.wait_for(started.wait(), 2)
                    stream = driver.Subscribe(pb.SubscribeRequest(), None)
                    next_event = asyncio.create_task(anext(stream))
                    await asyncio.sleep(0)
                    values = Struct()
                    values.update({"username": "user@example.test", "password": "test-secret"})
                    self.assertTrue((await driver.ApplyConfiguration(pb.ApplyConfigurationRequest(values=values), None)).ok)
                    release.set()
                    event = await asyncio.wait_for(next_event, 2)
                    self.assertEqual(event.kind, pb.Event.KIND_DEVICE_ADDED)
                    self.assertTrue(old.disconnected)
                    self.assertIs(next(iter(driver.records.values())).parent, new)
                    await stream.aclose()
            finally:
                release.set()
                await driver.close()

    async def test_login_change_retries_inflight_cached_address(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "driver.sqlite3")
            original = FakeDevice()
            first = KasaDriver()
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={original.host: original})):
                    self.assertTrue((await first.Init(pb.InitRequest(kernel_api_version="v1", database_path=path), None)).ok)
                    await asyncio.wait_for(first.initial_scan.wait(), 2)
            finally:
                await first.close()
            restarted = KasaDriver()
            stale = FakeDevice()
            fresh = FakeDevice()
            started, release = asyncio.Event(), asyncio.Event()
            calls = []

            async def discover(host, **kwargs):
                calls.append(kwargs["credentials"])
                if len(calls) == 1:
                    started.set()
                    await release.wait()
                    return stale
                return fresh

            try:
                with patch("iaut_kasa.driver.Discover.discover_single", side_effect=discover):
                    request = pb.InitRequest(kernel_api_version="v1", database_path=path, config={"broadcast": "false"})
                    self.assertTrue((await restarted.Init(request, None)).ok)
                    await asyncio.wait_for(started.wait(), 2)
                    values = Struct()
                    values.update({"username": "user@example.test", "password": "test-secret"})
                    self.assertTrue((await restarted.ApplyConfiguration(pb.ApplyConfigurationRequest(values=values), None)).ok)
                    release.set()
                    for _ in range(100):
                        if restarted.records:
                            break
                        await asyncio.sleep(0.01)
                    self.assertEqual(len(calls), 2)
                    self.assertIs(next(iter(restarted.records.values())).parent, fresh)
                    self.assertEqual(calls[-1].username, "user@example.test")
                    self.assertTrue(stale.disconnected)
            finally:
                release.set()
                await restarted.close()

    async def test_login_is_write_only_and_persists(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "driver.sqlite3")
            driver = KasaDriver()
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={})):
                    self.assertTrue((await driver.Init(pb.InitRequest(kernel_api_version="v1", database_path=path), None)).ok)
                    await asyncio.wait_for(driver.initial_scan.wait(), 2)
                    form = await driver.GetConfiguration(pb.GetConfigurationRequest(), None)
                    fields = {field.key: field for field in form.fields}
                    self.assertEqual(fields["password"].type, pb.ConfigurationField.TYPE_PASSWORD)
                    self.assertFalse(fields["username"].HasField("value"))
                    self.assertFalse(fields["password"].HasField("value"))
                    for incomplete in ({"username": "user@example.test"}, {"password": "test-secret"}):
                        values = Struct()
                        values.update(incomplete)
                        result = await driver.ApplyConfiguration(pb.ApplyConfigurationRequest(values=values), None)
                        self.assertFalse(result.ok)
                        self.assertNotIn("user@example.test", result.error)
                        self.assertNotIn("test-secret", result.error)
                        self.assertIsNone(driver.config.credentials)
                    values = Struct()
                    values.update({"username": "user@example.test", "password": "test-secret"})
                    self.assertTrue((await driver.ApplyConfiguration(pb.ApplyConfigurationRequest(values=values), None)).ok)
                    form = await driver.GetConfiguration(pb.GetConfigurationRequest(), None)
                    self.assertNotIn("user@example.test", str(form))
                    self.assertNotIn("test-secret", str(form))
                    conflict = Struct()
                    conflict.update({"clear_credentials": True, "password": "new-secret"})
                    self.assertFalse((await driver.ApplyConfiguration(pb.ApplyConfigurationRequest(values=conflict), None)).ok)
                    values = Struct()
                    values.update({"username": "", "password": "", "dimming": True})
                    self.assertTrue((await driver.ApplyConfiguration(pb.ApplyConfigurationRequest(values=values), None)).ok)
            finally:
                await driver.close()
            restarted = KasaDriver()
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={})):
                    self.assertTrue((await restarted.Init(pb.InitRequest(kernel_api_version="v1", database_path=path), None)).ok)
                    self.assertEqual(restarted.config.credentials.username, "user@example.test")
                    self.assertEqual(restarted.config.credentials.password, "test-secret")
                    form = await restarted.GetConfiguration(pb.GetConfigurationRequest(), None)
                    self.assertNotIn("user@example.test", str(form))
                    self.assertNotIn("test-secret", str(form))
                    values = Struct()
                    values.update({"clear_credentials": True})
                    self.assertTrue((await restarted.ApplyConfiguration(pb.ApplyConfigurationRequest(values=values), None)).ok)
                    self.assertIsNone(restarted.config.credentials)
            finally:
                await restarted.close()
            cleared = KasaDriver()
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={})):
                    request = pb.InitRequest(kernel_api_version="v1", database_path=path,
                                             config={"username": "legacy", "password": "legacy-secret"})
                    self.assertTrue((await cleared.Init(request, None)).ok)
                    self.assertIsNone(cleared.config.credentials)
            finally:
                await cleared.close()

    async def test_login_change_persists_complete_credentials_from_boot_config(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "driver.sqlite3")
            driver = KasaDriver()
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={})):
                    request = pb.InitRequest(kernel_api_version="v1", database_path=path,
                                             config={"username": "user@example.test", "password": "old-secret"})
                    self.assertTrue((await driver.Init(request, None)).ok)
                    values = Struct()
                    values.update({"password": "new-secret"})
                    self.assertTrue((await driver.ApplyConfiguration(pb.ApplyConfigurationRequest(values=values), None)).ok)
            finally:
                await driver.close()
            restarted = KasaDriver()
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={})):
                    self.assertTrue((await restarted.Init(pb.InitRequest(kernel_api_version="v1", database_path=path), None)).ok)
                    self.assertEqual(restarted.config.credentials.username, "user@example.test")
                    self.assertEqual(restarted.config.credentials.password, "new-secret")
            finally:
                await restarted.close()

    async def test_login_database_failure_keeps_previous_credentials(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "driver.sqlite3")
            driver = KasaDriver()
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={})):
                    request = pb.InitRequest(kernel_api_version="v1", database_path=path,
                                             config={"username": "user@example.test", "password": "old-secret"})
                    self.assertTrue((await driver.Init(request, None)).ok)
                    driver.database.execute("PRAGMA query_only=ON")
                    values = Struct()
                    values.update({"username": "new@example.test", "password": "new-secret"})
                    result = await driver.ApplyConfiguration(pb.ApplyConfigurationRequest(values=values), None)
                    self.assertFalse(result.ok)
                    self.assertNotIn("new@example.test", result.error)
                    self.assertNotIn("new-secret", result.error)
                    self.assertEqual(driver.config.credentials.username, "user@example.test")
                    self.assertEqual(driver.config.credentials.password, "old-secret")
            finally:
                await driver.close()

    async def test_dimmer_brightness_over_grpc(self):
        with tempfile.TemporaryDirectory() as directory:
            server = grpc.aio.server()
            driver = KasaDriver()
            rpc.add_DriverServicer_to_server(driver, server)
            self.assertNotEqual(server.add_insecure_port(f"unix:{Path(directory) / 'driver.sock'}"), 0)
            await server.start()
            dimmer = FakeDevice("dimmer", device_type=DeviceType.Dimmer)
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={dimmer.host: dimmer})):
                    async with grpc.aio.insecure_channel(f"unix:{Path(directory) / 'driver.sock'}") as channel:
                        client = rpc.DriverStub(channel)
                        init = await client.Init(pb.InitRequest(kernel_api_version="v1", config={"dimming": "true"}))
                        self.assertTrue(init.ok)
                        found = await client.Discover(pb.DiscoverRequest(), timeout=3)
                        device = found.devices[0]
                        self.assertEqual({io.id for io in device.outputs}, {"switch", "brightness"})
                        result = await client.Command(pb.CommandRequest(device_id=device.id, io_id="brightness", value="65"))
                        self.assertEqual(result.status, pb.CommandResponse.STATUS_DONE, result.error)
                        self.assertEqual(dimmer.calls, [("brightness", 65)])
                        found = await client.Discover(pb.DiscoverRequest(), timeout=3)
                        self.assertEqual({io.id: io.value for io in found.devices[0].outputs}, {"switch": "on", "brightness": "65"})
            finally:
                await server.stop(0)
                await driver.close()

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

    async def test_configuration_form_persists_and_rescans(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "driver.sqlite3")
            server = grpc.aio.server()
            driver = KasaDriver()
            rpc.add_DriverServicer_to_server(driver, server)
            socket = str(Path(directory) / "driver.sock")
            self.assertNotEqual(server.add_insecure_port(f"unix:{socket}"), 0)
            await server.start()
            broadcast = AsyncMock(return_value={})
            direct = AsyncMock(return_value=None)
            try:
                with patch("iaut_kasa.driver.Discover.discover", new=broadcast), patch("iaut_kasa.driver.Discover.discover_single", new=direct):
                    async with grpc.aio.insecure_channel(f"unix:{socket}") as channel:
                        client = rpc.DriverStub(channel)
                        init = await client.Init(pb.InitRequest(kernel_api_version="v1", database_path=path))
                        self.assertTrue(init.ok)
                        self.assertEqual(init.manifest.configuration_mode, pb.Configuration.MODE_FORM)
                        form = await client.GetConfiguration(pb.GetConfigurationRequest())
                        fields = {field.key: field.value for field in form.fields}
                        self.assertTrue(fields["broadcast"].bool_value)
                        self.assertFalse(fields["dimming"].bool_value)
                        self.assertEqual(fields["ranges"].string_value, "")
                        values = Struct()
                        values.update({"broadcast": False, "dimming": True, "ranges": "192.0.2.1-192.0.2.2",
                                       "username": "user@example.test", "password": "test-secret"})
                        self.assertTrue((await client.ApplyConfiguration(pb.ApplyConfigurationRequest(values=values))).ok)
                        form = await client.GetConfiguration(pb.GetConfigurationRequest())
                        fields = {field.key: field for field in form.fields}
                        self.assertFalse(fields["username"].HasField("value"))
                        self.assertFalse(fields["password"].HasField("value"))
                        self.assertNotIn("user@example.test", str(form))
                        self.assertNotIn("test-secret", str(form))
                        for _ in range(100):
                            if direct.await_count >= 2:
                                break
                            await asyncio.sleep(0.01)
                        self.assertEqual([call.args[0] for call in direct.await_args_list], ["192.0.2.1", "192.0.2.2"])
                        values.update({"ranges": "192.0.0.0/8"})
                        rejected = await client.ApplyConfiguration(pb.ApplyConfigurationRequest(values=values))
                        self.assertFalse(rejected.ok)
                        self.assertIn("1024", rejected.error)
                        form = await client.GetConfiguration(pb.GetConfigurationRequest())
                        self.assertEqual(next(field for field in form.fields if field.key == "ranges").value.string_value,
                                         "192.0.2.1-192.0.2.2")
                        await client.Shutdown(pb.ShutdownRequest())
                    restarted = KasaDriver()
                    try:
                        init = await restarted.Init(pb.InitRequest(kernel_api_version="v1", database_path=path,
                                                                  config={"ranges": "192.0.2.10/32"}), None)
                        self.assertTrue(init.ok)
                        self.assertEqual(restarted.config.ranges, "192.0.2.1-192.0.2.2")
                        self.assertFalse(restarted.config.broadcast)
                        self.assertTrue(restarted.config.dimming)
                        self.assertEqual(restarted.config.credentials.username, "user@example.test")
                        self.assertEqual(restarted.config.credentials.password, "test-secret")
                        empty = Struct()
                        empty.update({"ranges": ""})
                        self.assertTrue((await restarted.ApplyConfiguration(pb.ApplyConfigurationRequest(values=empty), None)).ok)
                        self.assertEqual(restarted.config.range_hosts, ())
                    finally:
                        await restarted.close()
                    cleared = KasaDriver()
                    try:
                        init = await cleared.Init(pb.InitRequest(kernel_api_version="v1", database_path=path,
                                                                config={"ranges": "192.0.2.10/32"}), None)
                        self.assertTrue(init.ok)
                        self.assertEqual(cleared.config.range_hosts, ())
                        self.assertFalse(cleared.config.broadcast)
                    finally:
                        await cleared.close()
            finally:
                await server.stop(0)
                await driver.close()

    async def test_changed_ranges_interrupt_an_in_progress_scan(self):
        with tempfile.TemporaryDirectory() as directory:
            driver = KasaDriver()
            started, release = asyncio.Event(), asyncio.Event()
            attempted = []

            async def discover(host, **kwargs):
                attempted.append(host)
                if host == "192.0.2.1":
                    started.set()
                    await release.wait()
                return None

            with patch("iaut_kasa.driver.Discover.discover_single", side_effect=discover):
                try:
                    init = await driver.Init(pb.InitRequest(
                        kernel_api_version="v1", database_path=str(Path(directory) / "driver.sqlite3"),
                        config={"broadcast": "false", "ranges": "192.0.2.1-192.0.2.2"}), None)
                    self.assertTrue(init.ok)
                    await asyncio.wait_for(started.wait(), 2)
                    values = Struct()
                    values.update({"ranges": "192.0.2.3/32"})
                    self.assertTrue((await driver.ApplyConfiguration(pb.ApplyConfigurationRequest(values=values), None)).ok)
                    release.set()
                    for _ in range(100):
                        if "192.0.2.3" in attempted:
                            break
                        await asyncio.sleep(0.01)
                    self.assertEqual(attempted, ["192.0.2.1", "192.0.2.3"])
                finally:
                    release.set()
                    await driver.close()

    async def test_failed_configuration_write_keeps_previous_settings(self):
        with tempfile.TemporaryDirectory() as directory:
            driver = KasaDriver()
            with patch("iaut_kasa.driver.Discover.discover", new=AsyncMock(return_value={})):
                try:
                    init = await driver.Init(pb.InitRequest(
                        kernel_api_version="v1", database_path=str(Path(directory) / "driver.sqlite3")), None)
                    self.assertTrue(init.ok)
                    driver.database.execute("PRAGMA query_only=ON")
                    values = Struct()
                    values.update({"ranges": "192.0.2.1/32"})
                    response = await driver.ApplyConfiguration(pb.ApplyConfigurationRequest(values=values), None)
                    self.assertFalse(response.ok)
                    self.assertIn("could not save", response.error)
                    self.assertEqual(driver.config.ranges, "")
                finally:
                    await driver.close()
