"""IAUT v1 driver backed by python-kasa."""

from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import logging
import sqlite3
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field

import grpc
from google.protobuf.struct_pb2 import Value
from kasa import Credentials, Device, Discover
from kasa.device_type import DeviceType
from kasa.exceptions import KasaException
from kasa.feature import Feature

from iaut.driver.v1 import driver_pb2 as pb
from iaut.driver.v1 import driver_pb2_grpc as rpc

LOG = logging.getLogger(__name__)
SUPPORTED = {DeviceType.Plug, DeviceType.WallSwitch, DeviceType.Dimmer, DeviceType.StripSocket}
NETWORK_ERRORS = (KasaException, OSError, asyncio.TimeoutError)
MAX_RANGE_HOSTS = 1024


def parse_ranges(value: str) -> tuple[str, ...]:
    if len(value) > 4096:
        raise ValueError("ranges must be at most 4096 characters")
    hosts: dict[str, None] = {}
    try:
        for item in (part.strip() for part in value.split(",")):
            if not item:
                continue
            if "-" in item:
                start, end = item.split("-", 1)
                first, last = ipaddress.IPv4Address(start.strip()), ipaddress.IPv4Address(end.strip())
                count = int(last) - int(first) + 1
                if count < 1:
                    raise ValueError("range end precedes start")
                if count > MAX_RANGE_HOSTS:
                    raise ValueError("range is too large")
                addresses = (ipaddress.IPv4Address(int(first) + offset) for offset in range(count))
            else:
                network = ipaddress.IPv4Network(item, strict=False)
                if network.num_addresses > MAX_RANGE_HOSTS + 2:
                    raise ValueError("range is too large")
                addresses = network.hosts()
            for address in addresses:
                hosts[str(address)] = None
                if len(hosts) > MAX_RANGE_HOSTS:
                    raise ValueError("too many addresses")
    except ValueError as exc:
        raise ValueError(f"ranges must be IPv4 CIDRs or start-end ranges with at most {MAX_RANGE_HOSTS} unique addresses") from exc
    return tuple(hosts)


@dataclass(frozen=True)
class Config:
    target: str
    interface: str | None
    hosts: tuple[str, ...]
    ranges: str
    range_hosts: tuple[str, ...]
    broadcast: bool
    dimming: bool
    discovery_interval: int
    poll_interval: int
    credentials: Credentials | None = field(repr=False)

    @classmethod
    def parse(cls, values: dict[str, str]) -> Config:
        allowed = {"target", "interface", "hosts", "ranges", "broadcast", "dimming", "discovery_interval", "poll_interval", "username", "password"}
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
        ranges = values.get("ranges", "").strip()
        range_hosts = parse_ranges(ranges)
        broadcast = values.get("broadcast", "true").lower()
        if broadcast not in ("true", "false"):
            raise ValueError("broadcast must be true or false")
        dimming = values.get("dimming", "false").lower()
        if dimming not in ("true", "false"):
            raise ValueError("dimming must be true or false")
        if not 10 <= discovery_interval <= 86400 or not 2 <= poll_interval <= 3600:
            raise ValueError("discovery_interval must be 10-86400 and poll_interval 2-3600 seconds")
        username, password = values.get("username", ""), values.get("password", "")
        if len(username) > 4096 or len(password) > 4096:
            raise ValueError("username and password must each be at most 4096 characters")
        if bool(username) != bool(password):
            raise ValueError("username and password must both be provided")
        credentials = Credentials(username, password) if username else None
        return cls(target, values.get("interface") or None, hosts, ranges, range_hosts, broadcast == "true", dimming == "true",
                   discovery_interval, poll_interval, credentials)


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


def brightness_feature(device: Device) -> Feature | None:
    if device.device_type != DeviceType.Dimmer:
        return None
    feature = device.features.get("brightness")
    if (feature is None or feature.type != Feature.Type.Number or feature.attribute_setter is None
            or feature.minimum_value > 1 or feature.maximum_value < 100):
        return None
    return feature


def make_device(device: Device, parent: Device, dimming: bool = False) -> tuple[str, pb.Device]:
    identity = device_identity(device)
    key = "kasa-" + hashlib.sha256(identity.lower().encode()).hexdigest()
    state = "on" if device.is_on else "off"
    power = pb.IO(id="switch", name="Power", type=pb.IO.TYPE_TOGGLE, value=state)
    power_security = (pb.IO.AI_SECURITY_LEVEL_LOW
                      if device.device_type in (DeviceType.WallSwitch, DeviceType.Dimmer)
                      else pb.IO.AI_SECURITY_LEVEL_MEDIUM)
    output = pb.IO(id="switch", name="Power", type=pb.IO.TYPE_TOGGLE, value=state,
                   ai_security_level=power_security)
    inputs = [power]
    outputs = [output]
    try:
        feature = brightness_feature(device) if dimming else None
        if feature is not None:
            value = feature.value
            if isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= 100:
                brightness = str(value if device.is_on else 0)
                inputs.append(pb.IO(id="brightness", name="Brightness", type=pb.IO.TYPE_SLIDER, value=brightness,
                                    ranges=["0", "100", "1"]))
                outputs.append(pb.IO(id="brightness", name="Brightness", type=pb.IO.TYPE_SLIDER, value=brightness,
                                     ranges=["0", "100", "1"], ai_security_level=pb.IO.AI_SECURITY_LEVEL_MEDIUM))
    except (KasaException, ValueError, TypeError, KeyError, AttributeError) as exc:
        LOG.warning("Dimmer brightness is unavailable (%s)", type(exc).__name__)
    identifiers = [pb.DeviceIdentifier(type="id:kasa", value=identity)]
    # Strip outlets share their parent's MAC, so it cannot identify an outlet.
    if device is parent and device.mac:
        identifiers.append(pb.DeviceIdentifier(type="mac", value=device.mac))
    return identity, pb.Device(
        id=key, name=device.alias or device.model or "Kasa switch",
        domain="switch", icon="toggle_on", address=parent.host,
        inputs=inputs, outputs=outputs, identifiers=identifiers,
    )


class KasaDriver(rpc.DriverServicer):
    def __init__(self) -> None:
        self.config: Config | None = None
        self.config_values: dict[str, str] = {}
        self.database: sqlite3.Connection | None = None
        self.cached_hosts: dict[str, set[str]] = {}
        self.rescan = asyncio.Event()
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
        values = dict(request.config)
        database: sqlite3.Connection | None = None
        cached_hosts: dict[str, set[str]] = {}
        try:
            if request.database_path:
                database = sqlite3.connect(request.database_path)
                database.execute("CREATE TABLE IF NOT EXISTS kasa_settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
                database.execute("CREATE TABLE IF NOT EXISTS kasa_devices (identity TEXT PRIMARY KEY, host TEXT NOT NULL)")
                database.commit()
                for key, value in database.execute("SELECT key, value FROM kasa_settings WHERE key IN ('ranges', 'broadcast', 'dimming', 'username', 'password')"):
                    values[key] = value
                for identity, host in database.execute("SELECT identity, host FROM kasa_devices ORDER BY host"):
                    cached_hosts.setdefault(host, set()).add(identity)
            config = Config.parse(values)
        except (ValueError, sqlite3.Error) as exc:
            if database is not None:
                database.close()
            if isinstance(exc, sqlite3.Error):
                LOG.error("Could not load driver configuration database (%s)", type(exc).__name__)
                return pb.InitResponse(ok=False, error="could not load driver configuration")
            return pb.InitResponse(ok=False, error=str(exc))
        self.database = database
        self.cached_hosts = cached_hosts
        self.config_values = values
        self.config = config
        if database is None:
            LOG.warning("No driver database was supplied; configuration and persistent discovery cache are unavailable")
        for coroutine in (self._discovery_loop(), self._poll_loop()):
            task = asyncio.create_task(coroutine)
            task.add_done_callback(self._task_done)
            self.tasks.append(task)
        return pb.InitResponse(ok=True, manifest=pb.Manifest(
            name="Kasa switches", version="0.1.0", api_version="v1", publisher="IAUT",
            permissions=[pb.PERMISSION_NETWORK, pb.PERMISSION_LOCAL_DEVICES, pb.PERMISSION_FILESYSTEM],
            capabilities=[pb.CAPABILITY_DISCOVERY],
            configuration_mode=pb.Configuration.MODE_FORM if database is not None else pb.Configuration.MODE_NONE,
        ))

    async def GetConfiguration(self, request: pb.GetConfigurationRequest, context: grpc.aio.ServicerContext) -> pb.Configuration:
        if self.config is None or self.database is None:
            await context.abort(grpc.StatusCode.FAILED_PRECONDITION, "configuration is unavailable")
        return pb.Configuration(
            mode=pb.Configuration.MODE_FORM,
            title="Kasa settings",
            description="Configure discovery and optional dimmer brightness control.",
            fields=[
                pb.ConfigurationField(key="broadcast", label="Use broadcast discovery", type=pb.ConfigurationField.TYPE_CHECKBOX,
                                      value=Value(bool_value=self.config.broadcast)),
                pb.ConfigurationField(key="dimming", label="Enable dimmer brightness control", type=pb.ConfigurationField.TYPE_CHECKBOX,
                                      value=Value(bool_value=self.config.dimming)),
                pb.ConfigurationField(key="username", label="TP-Link account email", type=pb.ConfigurationField.TYPE_TEXT,
                                      description="Leave blank to keep the saved email. Stored unencrypted in the driver database."),
                pb.ConfigurationField(key="password", label="TP-Link account password", type=pb.ConfigurationField.TYPE_PASSWORD,
                                      description="Leave blank to keep the saved password. Stored unencrypted in the driver database."),
                pb.ConfigurationField(key="clear_credentials", label="Remove saved TP-Link login", type=pb.ConfigurationField.TYPE_CHECKBOX,
                                      value=Value(bool_value=False)),
                pb.ConfigurationField(key="ranges", label="IPv4 ranges", type=pb.ConfigurationField.TYPE_TEXT,
                                      description="Comma-separated CIDRs or start-end addresses, up to 1024 unique addresses.",
                                      value=Value(string_value=self.config.ranges)),
            ],
        )

    async def ApplyConfiguration(self, request: pb.ApplyConfigurationRequest, context: grpc.aio.ServicerContext) -> pb.ApplyConfigurationResponse:
        if self.config is None or self.database is None or self.closing:
            return pb.ApplyConfigurationResponse(ok=False, error="configuration is unavailable")
        updates: dict[str, str] = {}
        clear_credentials = False
        for key, value in request.values.fields.items():
            if key == "ranges" and value.WhichOneof("kind") == "string_value":
                updates[key] = value.string_value
            elif key in ("username", "password") and value.WhichOneof("kind") == "string_value":
                if value.string_value:
                    updates[key] = value.string_value
            elif key == "clear_credentials" and value.WhichOneof("kind") == "bool_value":
                clear_credentials = value.bool_value
            elif key in ("broadcast", "dimming") and value.WhichOneof("kind") == "bool_value":
                updates[key] = "true" if value.bool_value else "false"
            else:
                return pb.ApplyConfigurationResponse(ok=False, error="invalid configuration field or value")
        if clear_credentials:
            if "username" in updates or "password" in updates:
                return pb.ApplyConfigurationResponse(ok=False, error="remove credentials or enter new credentials, not both")
            updates.update({"username": "", "password": ""})
        async with self.lock:
            if self.closing or self.database is None:
                return pb.ApplyConfigurationResponse(ok=False, error="configuration is unavailable")
            values = {**self.config_values, **updates}
            try:
                config = Config.parse(values)
                if "username" in updates or "password" in updates:
                    updates.update({"username": values.get("username", ""), "password": values.get("password", "")})
                with self.database:
                    self.database.executemany(
                        "INSERT INTO kasa_settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                        updates.items(),
                    )
            except ValueError as exc:
                return pb.ApplyConfigurationResponse(ok=False, error=str(exc))
            except sqlite3.Error as exc:
                LOG.error("Could not save driver configuration (%s)", type(exc).__name__)
                return pb.ApplyConfigurationResponse(ok=False, error="could not save driver configuration")
            previous = self.config
            self.config_values = values
            self.config = config
            credentials_changed = previous is not None and previous.credentials != config.credentials
            if credentials_changed:
                for record in self.records.values():
                    self.cached_hosts.setdefault(record.parent.host, set()).add(record.identity.lower())
                    self._emit(pb.Event(kind=pb.Event.KIND_DEVICE_REMOVED, device_id=record.message.id))
                self.records.clear()
                for parent in self.parents.values():
                    try:
                        await parent.disconnect()
                    except NETWORK_ERRORS as exc:
                        LOG.warning("Kasa disconnect failed (%s)", type(exc).__name__)
                self.parents.clear()
            elif previous is not None and previous.dimming != config.dimming:
                for parent in self.parents.values():
                    self._apply_parent(parent)
            self.rescan.set()
        return pb.ApplyConfigurationResponse(ok=True)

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

        if request.io_id == "switch":
            if request.value not in ("on", "off"):
                return failed("unknown IO or value; expected switch on/off")
        elif request.io_id == "brightness":
            if not request.value.isascii() or not request.value.isdecimal() or len(request.value) > 3:
                return failed("brightness must be an integer from 0 to 100")
            if str(int(request.value)) != request.value or int(request.value) > 100:
                return failed("brightness must be an integer from 0 to 100")
        else:
            return failed("unknown IO")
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
                if request.io_id == "brightness":
                    feature = brightness_feature(record.device) if self.config and self.config.dimming else None
                    if feature is None or not any(io.id == "brightness" for io in record.message.outputs):
                        return failed("brightness control is unavailable")
                    if request.value == "0":
                        await record.device.turn_off()
                    else:
                        await feature.set_value(int(request.value))
                    await record.parent.update()
                    if request.value != "0" and not record.device.is_on:
                        await record.device.turn_on()
                elif request.value == "on":
                    await record.device.turn_on()
                else:
                    await record.device.turn_off()
                await record.parent.update()
                if device_identity(record.device).lower() != record.identity.lower():
                    return failed("device identity changed after command")
                self._apply_parent(record.parent)
                current = self.records.get(request.device_id)
                actual = next((io.value for io in current.message.outputs if io.id == request.io_id), None) if current else None
                if actual != request.value:
                    return failed("device did not report requested state")
            except (KasaException, OSError, asyncio.TimeoutError, ValueError, TypeError, KeyError, AttributeError) as exc:
                LOG.warning("Device command/update failed (%s)", type(exc).__name__)
                return failed("device communication failed; command may have taken effect")
        return pb.CommandResponse(command_id=request.command_id, status=pb.CommandResponse.STATUS_DONE)

    async def Subscribe(self, request: pb.SubscribeRequest, context: grpc.aio.ServicerContext):
        queue: asyncio.Queue[pb.Event | None] = asyncio.Queue()
        async with self.lock:
            self.subscribers.add(queue)
            for record in self.records.values():
                queue.put_nowait(pb.Event(kind=pb.Event.KIND_DEVICE_ADDED, device=record.message))
                for output in record.message.outputs:
                    queue.put_nowait(pb.Event(kind=pb.Event.KIND_STATE, device_id=record.message.id,
                                             io_id=output.id, value=output.value))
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
                identity, message = make_device(device, parent, self.config.dimming if self.config else False)
            except (KasaException, ValueError) as exc:
                LOG.warning("Skipping device with unavailable identity or state (%s)", type(exc).__name__)
                complete = False
                continue
            present.add(message.id)
            previous = self.records.get(message.id)
            self.records[message.id] = Record(parent, device, identity, message)
            if (previous is None or previous.message.name != message.name or previous.message.address != message.address
                    or [io.id for io in previous.message.outputs] != [io.id for io in message.outputs]):
                self._emit(pb.Event(kind=pb.Event.KIND_DEVICE_ADDED, device=message))
            if previous is not None:
                old_values = {io.id: io.value for io in previous.message.outputs}
                for output in message.outputs:
                    if output.id in old_values and old_values[output.id] != output.value:
                        self._emit(pb.Event(kind=pb.Event.KIND_STATE, device_id=message.id,
                                            io_id=output.id, value=output.value, unix_ms=int(time.time() * 1000)))
        if complete:
            for key, record in list(self.records.items()):
                if record.parent is parent and key not in present:
                    del self.records[key]
                    self._emit(pb.Event(kind=pb.Event.KIND_DEVICE_REMOVED, device_id=key))

    async def _discover_candidates(self, config: Config) -> AsyncIterator[tuple[str, Device, set[str] | None]]:
        self.failure = ""
        cached_hosts, self.cached_hosts = self.cached_hosts, {}

        def restore_cached_hosts() -> None:
            for cached_host, identities in cached_hosts.items():
                self.cached_hosts.setdefault(cached_host, set()).update(identities)

        for host, identities in cached_hosts.items():
            if self.config is not config:
                restore_cached_hosts()
                return
            try:
                device = await Discover.discover_single(host, credentials=config.credentials, timeout=3, discovery_timeout=3)
                if device is not None:
                    if self.config is not config:
                        restore_cached_hosts()
                        try:
                            await device.disconnect()
                        except NETWORK_ERRORS as exc:
                            LOG.warning("Kasa disconnect failed (%s)", type(exc).__name__)
                        return
                    yield host, device, identities
                else:
                    LOG.info("Cached Kasa address did not respond; continuing discovery")
            except asyncio.TimeoutError:
                LOG.info("Cached Kasa address did not respond; continuing discovery")
            except NETWORK_ERRORS as exc:
                LOG.warning("Cached Kasa address discovery failed (%s); continuing discovery", type(exc).__name__)
        if self.config is not config:
            restore_cached_hosts()
            return
        if cached_hosts and self.records:
            self.initial_scan.set()
        found: dict[str, Device] = {}
        if config.broadcast:
            try:
                found = await Discover.discover(target=config.target, interface=config.interface,
                                                credentials=config.credentials, discovery_timeout=3, timeout=3)
            except NETWORK_ERRORS as exc:
                self.failure = "network discovery failed"
                LOG.warning("Network discovery failed (%s)", type(exc).__name__)
        seen = set(found)
        for host, device in found.items():
            yield host, device, None
        explicit = set(config.hosts)
        for host in (*config.hosts, *config.range_hosts):
            if self.config is not config:
                return
            if host in seen:
                continue
            seen.add(host)
            try:
                device = await Discover.discover_single(host, credentials=config.credentials, timeout=3, discovery_timeout=3)
                if device is None:
                    if host in explicit:
                        self.failure = "one or more configured hosts could not be discovered"
                        LOG.warning("Configured Kasa host did not respond")
                    continue
                yield host, device, None
            except asyncio.TimeoutError:
                if host in explicit:
                    self.failure = "one or more configured hosts could not be discovered"
                    LOG.warning("Configured Kasa host did not respond")
            except NETWORK_ERRORS as exc:
                self.failure = "one or more configured addresses could not be scanned"
                LOG.warning("Configured Kasa address discovery failed (%s)", type(exc).__name__)

    async def _scan(self) -> None:
        assert self.config is not None
        config = self.config
        async for host, discovered, expected in self._discover_candidates(config):
            async with self.lock:
                if self.config is not config:
                    if all(discovered is not parent for parent in self.parents.values()):
                        try:
                            await discovered.disconnect()
                        except NETWORK_ERRORS as exc:
                            LOG.warning("Kasa disconnect failed (%s)", type(exc).__name__)
                    continue
                if expected is not None:
                    try:
                        await discovered.update()
                        identities = {device_identity(device).lower() for device in switch_devices(discovered)}
                        if not identities.intersection(expected):
                            LOG.warning("Cached Kasa address returned a different device; continuing discovery")
                            await discovered.disconnect()
                            continue
                    except (KasaException, OSError, asyncio.TimeoutError, ValueError) as exc:
                        LOG.warning("Could not verify cached Kasa device (%s); continuing discovery", type(exc).__name__)
                        try:
                            await discovered.disconnect()
                        except NETWORK_ERRORS as close_exc:
                            LOG.warning("Kasa disconnect failed (%s)", type(close_exc).__name__)
                        continue
                parent = self.parents.get(host, discovered)
                try:
                    try:
                        if expected is None or parent is not discovered:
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
                    if self.database is not None:
                        try:
                            with self.database:
                                self.database.executemany(
                                    "INSERT INTO kasa_devices (identity, host) VALUES (?, ?) "
                                    "ON CONFLICT(identity) DO UPDATE SET host = excluded.host "
                                    "WHERE host != excluded.host",
                                    ((record.identity.lower(), host) for record in self.records.values()
                                     if record.parent is parent),
                                )
                        except sqlite3.Error as exc:
                            self.failure = "could not save discovered device addresses"
                            LOG.error("Could not save discovered Kasa addresses (%s)", type(exc).__name__)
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
            self.rescan.clear()
            try:
                await self._scan()
            finally:
                self.initial_scan.set()
            try:
                await asyncio.wait_for(self.rescan.wait(), timeout=self.config.discovery_interval)
            except asyncio.TimeoutError:
                pass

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
            if self.database is not None:
                try:
                    self.database.close()
                except sqlite3.Error as exc:
                    failures += 1
                    LOG.error("Could not close driver configuration database (%s)", type(exc).__name__)
                self.database = None
            self.closed = True
            if failures:
                raise RuntimeError(f"driver cleanup failed for {failures} resource(s)")
