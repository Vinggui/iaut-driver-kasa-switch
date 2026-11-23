"""IAUT v1 driver backed by python-kasa."""

from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import logging
import time
from dataclasses import dataclass, field

import grpc
from kasa import Credentials, Device, Discover
from kasa.device_type import DeviceType
from kasa.exceptions import KasaException

from iaut.driver.v1 import driver_pb2 as pb
from iaut.driver.v1 import driver_pb2_grpc as rpc

LOG = logging.getLogger(__name__)
SUPPORTED = {DeviceType.Plug, DeviceType.WallSwitch, DeviceType.Dimmer, DeviceType.StripSocket}
NETWORK_ERRORS = (KasaException, OSError, asyncio.TimeoutError)


@dataclass(frozen=True)
class Config:
    target: str
    interface: str | None
    hosts: tuple[str, ...]
    discovery_interval: int
    poll_interval: int
    credentials: Credentials | None = field(repr=False)

    @classmethod
    def parse(cls, values: dict[str, str]) -> Config:
        allowed = {"target", "interface", "hosts", "discovery_interval", "poll_interval", "username", "password"}
        unknown = set(values) - allowed
        if unknown:
            raise ValueError(f"unknown configuration keys: {', '.join(sorted(unknown))}")
        target = values.get("target", "255.255.255.255")
        try:
            ipaddress.IPv4Address(target)
            hosts = tuple(str(ipaddress.IPv4Address(host.strip())) for host in values.get("hosts", "").split(",") if host.strip())
            discovery_interval = int(values.get("discovery_interval", "60"))
            poll_interval = int(values.get("poll_interval", "10"))
        except ValueError as exc:
            raise ValueError("target and hosts must be IPv4 addresses and intervals must be integers") from exc
        if not 10 <= discovery_interval <= 86400 or not 2 <= poll_interval <= 3600:
            raise ValueError("discovery_interval must be 10-86400 and poll_interval 2-3600 seconds")
        username, password = values.get("username", ""), values.get("password", "")
        if bool(username) != bool(password):
            raise ValueError("username and password must both be provided")
        credentials = Credentials(username, password) if username else None
        return cls(target, values.get("interface") or None, hosts, discovery_interval, poll_interval, credentials)


@dataclass
class Record:
    parent: Device
    device: Device
    identity: str
    message: pb.Device


def device_identity(device: Device) -> str:
    identity = device.device_id.strip()
    if not identity:
        raise ValueError("device has no stable ID")
    return identity


def switch_devices(parent: Device) -> list[Device]:
    children = [child for child in parent.children if child.device_type in SUPPORTED]
    if children or parent.device_type == DeviceType.Strip:
        return children
    return [parent] if parent.device_type in SUPPORTED else []


def make_device(device: Device, parent: Device) -> tuple[str, pb.Device]:
    identity = device_identity(device)
    key = "kasa-" + hashlib.sha256(identity.lower().encode()).hexdigest()
    state = "on" if device.is_on else "off"
    power = pb.IO(id="switch", name="Power", type=pb.IO.TYPE_TOGGLE, value=state)
    output = pb.IO(id="switch", name="Power", type=pb.IO.TYPE_TOGGLE, value=state,
                   ai_security_level=pb.IO.AI_SECURITY_LEVEL_MEDIUM)
    identifiers = [pb.DeviceIdentifier(type="id:kasa", value=identity)]
    # Strip outlets share their parent's MAC, so it cannot identify an outlet.
    if device is parent and device.mac:
        identifiers.append(pb.DeviceIdentifier(type="mac", value=device.mac))
    return identity, pb.Device(
        id=key, name=device.alias or device.model or "Kasa switch",
        domain="switch", icon="toggle_on", address=parent.host,
        inputs=[power], outputs=[output], identifiers=identifiers,
    )


class KasaDriver(rpc.DriverServicer):
    def __init__(self) -> None:
        self.config: Config | None = None
        self.records: dict[str, Record] = {}
        self.parents: dict[str, Device] = {}
        self.lock = asyncio.Lock()
        self.subscribers: set[asyncio.Queue[pb.Event | None]] = set()
        self.initial_scan = asyncio.Event()
        self.stopped = asyncio.Event()
        self.tasks: list[asyncio.Task[None]] = []
        self.failure = ""
        self.fatal = False
        self.closing = False
        self.closed = False
        self.close_lock = asyncio.Lock()

    async def Init(self, request: pb.InitRequest, context: grpc.aio.ServicerContext) -> pb.InitResponse:
        if self.config is not None:
            return pb.InitResponse(ok=False, error="driver already initialized")
        if request.kernel_api_version != "v1":
            return pb.InitResponse(ok=False, error="unsupported kernel API version")
        try:
            self.config = Config.parse(dict(request.config))
        except ValueError as exc:
            return pb.InitResponse(ok=False, error=str(exc))
        for coroutine in (self._discovery_loop(), self._poll_loop()):
            task = asyncio.create_task(coroutine)
            task.add_done_callback(self._task_done)
            self.tasks.append(task)
        return pb.InitResponse(ok=True, manifest=pb.Manifest(
            name="Kasa switches", version="0.1.0", api_version="v1", publisher="IAUT",
            permissions=[pb.PERMISSION_NETWORK, pb.PERMISSION_LOCAL_DEVICES],
            capabilities=[pb.CAPABILITY_DISCOVERY],
        ))

    def _task_done(self, task: asyncio.Task[None]) -> None:
        if not task.cancelled() and task.exception() is not None:
            self.fatal = True
            self.failure = "driver background task failed"
            LOG.error("Background task failed (%s)", type(task.exception()).__name__)
            self.initial_scan.set()

    async def Health(self, request: pb.HealthRequest, context: grpc.aio.ServicerContext) -> pb.HealthResponse:
        if self.config is None:
            return pb.HealthResponse(status=pb.HealthResponse.STATUS_STARTING)
        if self.fatal:
            return pb.HealthResponse(status=pb.HealthResponse.STATUS_FAILING, detail=self.failure)
        return pb.HealthResponse(status=pb.HealthResponse.STATUS_READY, detail=self.failure)

    async def Discover(self, request: pb.DiscoverRequest, context: grpc.aio.ServicerContext) -> pb.DiscoverResponse:
        if self.config is None:
            await context.abort(grpc.StatusCode.FAILED_PRECONDITION, "driver is not initialized")
        try:
            await asyncio.wait_for(self.initial_scan.wait(), timeout=8)
        except asyncio.TimeoutError:
            LOG.warning("Initial discovery is still running; later devices will be reported as events")
        async with self.lock:
            return pb.DiscoverResponse(devices=[r.message for r in self.records.values()])

    async def Command(self, request: pb.CommandRequest, context: grpc.aio.ServicerContext) -> pb.CommandResponse:
        def failed(message: str) -> pb.CommandResponse:
            return pb.CommandResponse(command_id=request.command_id, status=pb.CommandResponse.STATUS_FAILED, error=message)

        if request.io_id != "switch" or request.value not in ("on", "off"):
            return failed("unknown IO or value; expected switch on/off")
        async with self.lock:
            if self.closing:
                return failed("driver is shutting down")
            record = self.records.get(request.device_id)
            if record is None:
                return failed("unknown device")
            try:
                await record.parent.update()
                candidates = switch_devices(record.parent)
                matching = [device for device in candidates if device_identity(device).lower() == record.identity.lower()]
                if len(matching) != 1:
                    return failed("device identity changed; refusing command")
                record.device = matching[0]
                if request.value == "on":
                    await record.device.turn_on()
                else:
                    await record.device.turn_off()
                await record.parent.update()
                if device_identity(record.device).lower() != record.identity.lower():
                    return failed("device identity changed after command")
                self._apply_parent(record.parent)
                current = self.records.get(request.device_id)
                if current is None or current.message.outputs[0].value != request.value:
                    return failed("device did not report requested state")
                self._emit(pb.Event(kind=pb.Event.KIND_STATE, device_id=request.device_id,
                                    io_id="switch", value=request.value, unix_ms=int(time.time() * 1000)))
            except (KasaException, OSError, asyncio.TimeoutError, ValueError) as exc:
                LOG.warning("Device command/update failed (%s)", type(exc).__name__)
                return failed("device communication failed; command may have taken effect")
        return pb.CommandResponse(command_id=request.command_id, status=pb.CommandResponse.STATUS_DONE)

    async def Subscribe(self, request: pb.SubscribeRequest, context: grpc.aio.ServicerContext):
        queue: asyncio.Queue[pb.Event | None] = asyncio.Queue()
        async with self.lock:
            self.subscribers.add(queue)
            for record in self.records.values():
                queue.put_nowait(pb.Event(kind=pb.Event.KIND_DEVICE_ADDED, device=record.message))
                queue.put_nowait(pb.Event(kind=pb.Event.KIND_STATE, device_id=record.message.id,
                                         io_id="switch", value=record.message.outputs[0].value))
        try:
            while True:
                event = await queue.get()
                if event is None:
                    await context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, "subscriber is too slow")
                yield event
        finally:
            self.subscribers.discard(queue)

    def _emit(self, event: pb.Event) -> None:
        for queue in tuple(self.subscribers):
            if queue.qsize() >= 1024:
                self.subscribers.discard(queue)
                queue.put_nowait(None)
                LOG.warning("Disconnected slow device event subscriber")
            else:
                queue.put_nowait(event)

    def _apply_parent(self, parent: Device) -> None:
        candidates = switch_devices(parent)
        present: set[str] = set()
        complete = True
        for device in candidates:
            if device.device_type not in SUPPORTED:
                continue
            try:
                identity, message = make_device(device, parent)
            except (KasaException, ValueError) as exc:
                LOG.warning("Skipping device with unavailable identity or state (%s)", type(exc).__name__)
                complete = False
                continue
            present.add(message.id)
            previous = self.records.get(message.id)
            self.records[message.id] = Record(parent, device, identity, message)
            if previous is None or previous.message.name != message.name or previous.message.address != message.address:
                self._emit(pb.Event(kind=pb.Event.KIND_DEVICE_ADDED, device=message))
            if previous is not None and previous.message.outputs[0].value != message.outputs[0].value:
                self._emit(pb.Event(kind=pb.Event.KIND_STATE, device_id=message.id,
                                    io_id="switch", value=message.outputs[0].value, unix_ms=int(time.time() * 1000)))
        if complete:
            for key, record in list(self.records.items()):
                if record.parent is parent and key not in present:
                    del self.records[key]
                    self._emit(pb.Event(kind=pb.Event.KIND_DEVICE_REMOVED, device_id=key))

    async def _scan(self) -> None:
        assert self.config is not None
        config = self.config
        try:
            found = await Discover.discover(target=config.target, interface=config.interface,
                                            credentials=config.credentials, discovery_timeout=3, timeout=3)
        except NETWORK_ERRORS as exc:
            self.failure = "network discovery failed"
            LOG.warning("Network discovery failed (%s)", type(exc).__name__)
            found = {}
        else:
            self.failure = ""
        for host in config.hosts:
            if host in found:
                continue
            try:
                device = await Discover.discover_single(host, credentials=config.credentials, timeout=3, discovery_timeout=3)
                if device is None:
                    self.failure = "one or more configured hosts could not be discovered"
                    LOG.warning("Configured Kasa host did not respond")
                    continue
                found[host] = device
            except NETWORK_ERRORS as exc:
                self.failure = "one or more configured hosts could not be discovered"
                LOG.warning("Configured Kasa host discovery failed (%s)", type(exc).__name__)
        for host, discovered in found.items():
            async with self.lock:
                parent = self.parents.get(host, discovered)
                try:
                    try:
                        await parent.update()
                    except NETWORK_ERRORS:
                        if parent is discovered:
                            raise
                        await discovered.update()
                        old_parent = parent
                        parent = discovered
                        for record in self.records.values():
                            if record.parent is old_parent:
                                record.parent = parent
                        self.parents[host] = parent
                        try:
                            await old_parent.disconnect()
                        except NETWORK_ERRORS as exc:
                            LOG.warning("Kasa disconnect failed (%s)", type(exc).__name__)
                    if parent is not discovered:
                        try:
                            await discovered.disconnect()
                        except NETWORK_ERRORS as exc:
                            LOG.warning("Kasa disconnect failed (%s)", type(exc).__name__)
                    candidates = switch_devices(parent)
                    displaced: dict[str, Device] = {}
                    for device in candidates:
                        if device.device_type not in SUPPORTED:
                            continue
                        try:
                            _, message = make_device(device, parent)
                        except (KasaException, ValueError):
                            continue
                        old = self.records.get(message.id)
                        if old is not None and old.parent is not parent:
                            displaced[old.parent.host] = old.parent
                    for old_host, old_parent in displaced.items():
                        self.parents.pop(old_host, None)
                        for key, record in list(self.records.items()):
                            if record.parent is old_parent:
                                del self.records[key]
                                self._emit(pb.Event(kind=pb.Event.KIND_DEVICE_REMOVED, device_id=key))
                        try:
                            await old_parent.disconnect()
                        except NETWORK_ERRORS as exc:
                            LOG.warning("Kasa disconnect failed (%s)", type(exc).__name__)
                    self._apply_parent(parent)
                    self.parents[host] = parent
                except NETWORK_ERRORS as exc:
                    self.failure = "one or more Kasa devices could not be updated"
                    LOG.warning("Kasa device update failed (%s)", type(exc).__name__)
                    if discovered is not self.parents.get(host):
                        try:
                            await discovered.disconnect()
                        except NETWORK_ERRORS as close_exc:
                            LOG.warning("Kasa disconnect failed (%s)", type(close_exc).__name__)

    async def _discovery_loop(self) -> None:
        assert self.config is not None
        while True:
            try:
                await self._scan()
            finally:
                self.initial_scan.set()
            await asyncio.sleep(self.config.discovery_interval)

    async def _poll_loop(self) -> None:
        assert self.config is not None
        while True:
            await asyncio.sleep(self.config.poll_interval)
            async with self.lock:
                for parent in self.parents.values():
                    try:
                        await parent.update()
                        self._apply_parent(parent)
                    except NETWORK_ERRORS as exc:
                        LOG.warning("Kasa polling failed (%s)", type(exc).__name__)

    async def PrepareBackup(self, request: pb.PrepareBackupRequest, context: grpc.aio.ServicerContext) -> pb.PrepareBackupResponse:
        return pb.PrepareBackupResponse(ok=False, error="backup is not supported")

    async def Shutdown(self, request: pb.ShutdownRequest, context: grpc.aio.ServicerContext) -> pb.ShutdownResponse:
        try:
            await self.close()
        except RuntimeError as exc:
            return pb.ShutdownResponse(ok=False, error=str(exc))
        finally:
            self.stopped.set()
        return pb.ShutdownResponse(ok=True)

    async def close(self) -> None:
        async with self.close_lock:
            if self.closed:
                return
            self.closing = True
            for task in self.tasks:
                task.cancel()
            results = await asyncio.gather(*self.tasks, return_exceptions=True)
            for result in results:
                if isinstance(result, Exception):
                    LOG.error("Background task failed during shutdown (%s)", type(result).__name__)
            failures = 0
            async with self.lock:
                for parent in self.parents.values():
                    try:
                        await parent.disconnect()
                    except NETWORK_ERRORS as exc:
                        failures += 1
                        LOG.warning("Kasa disconnect failed (%s)", type(exc).__name__)
                self.parents.clear()
            self.closed = True
            if failures:
                raise RuntimeError(f"could not disconnect {failures} Kasa device(s)")
