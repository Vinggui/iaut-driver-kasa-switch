# IAUT Kasa switch driver

A separate-process IAUT v1 driver using [python-kasa](https://github.com/python-kasa/python-kasa)
to discover and control supported TP-Link Kasa plugs, wall switches, dimmers,
and individual power-strip outlets on the local network. It controls power
on/off and, when enabled, brightness on compatible dimmers. Energy readings,
setup, and firmware updates are not implemented.
Device/model support depends on python-kasa and the device's firmware.

This driver has been tested with simulated devices, not physical hardware.
See [License](#license) before redistributing it together with python-kasa.

## Optional Compose sidecar

The image uses the same pinned Debian base as IAUT, installs dependencies from
`uv.lock`, and runs a manager that restarts the driver after it exits. From the
IAUT directory, build it with:

```sh
docker compose -f compose.yaml -f ../iaut-driver-kasa-switch/compose.iaut.yaml -f ../iaut-driver-kasa-switch/compose.iaut-build.yaml build kasa
```

Set `IAUT_KASA_SOURCE` to the driver directory if it is not the sibling shown
above. Alternatively, set `IAUT_KASA_IMAGE` to a trusted prebuilt image, pull it
before starting, and omit the build override. The image must include a manager
that starts the driver on `/run/iaut-kasa/driver.sock` and restarts it after
shutdown.

Add this entry to the existing `drivers` array of the selected IAUT config:

```json
{ "id": "kasa", "runtime": "external", "socket": "/run/iaut-kasa/driver.sock", "enabled": true, "source": "local", "config": {} }
```

Copy `compose.iaut.yaml` to IAUT's `compose.override.yaml` if it does not yet
exist; otherwise merge the two files without overwriting existing customization.
The generated helper and direct `docker compose` commands load the local override
automatically. When passing explicit `-f` arguments, include it last. Restart with
`up -d --wait`. The driver starts before IAUT so its image can initialize the
shared volumes with the correct ownership. The sidecar uses host networking for
LAN broadcast discovery, reducing network isolation; broadcasts may still fail on
some Docker Desktop or WSL setups.

The separate `kasa-data` volume may contain unencrypted credentials and is not
included in IAUT's data-volume backup. Back it up separately while IAUT and
Kasa are stopped. The shared socket is unauthenticated and must not be exposed
to unrelated containers or users.

## Install

Requires Python 3.11 or newer and [uv](https://docs.astral.sh/uv/getting-started/installation/)
on the IAUT host. From this repository:

```sh
uv sync --locked
```

This installs the driver into its own `.venv` using `uv.lock`. If the driver is
already running, stop IAUT before syncing its existing environment. `uv sync`
may remove packages not in the lockfile; preserve the old environment first if
you need to roll back. Other drivers have separate environments.

In the existing IAUT kernel configuration's `drivers` array, add an entry like
this, replacing the executable path with the absolute path on your machine:

```json
{
  "id": "kasa",
  "cmd": "/absolute/path/to/iaut-driver-kasa-switch/.venv/bin/iaut-driver-kasa-switch",
  "enabled": true,
  "source": "local",
  "config": {}
}
```

Restart IAUT. The driver discovers devices automatically; an administrator can
review and add them with **+** on the Devices page. Confirm that a switch
controls the intended device before using it in an automation. Wall-switch and
dimmer power controls default to Low (level 1) AI security. Plugs and power-strip
outlets remain Medium (level 2), since they may power non-lighting equipment.
An administrator can override these defaults in IAUT.

## Configuration

In IAUT, open **Drivers**, choose **Configure** for the Kasa driver, and enter
comma-separated IPv4 ranges, for example `192.168.1.0/24,
192.168.2.20-192.168.2.40`. Disable **Use broadcast discovery** if broadcasts
are blocked. Saving starts a fresh scan without restarting the driver; settings
are stored in its IAUT-provided database and survive restarts. Clear the ranges
field to stop range scanning. The configuration form requires a current IAUT
kernel that supplies a driver database.

Select **Enable dimmer brightness control** in the driver configuration to expose a
brightness slider for dimmers that report a compatible writable brightness feature.
It is off by default. Saving updates already discovered devices and persists the
setting. The slider accepts whole percentages from 0 to 100: 0 turns the device
off, and a nonzero value turns it on. Brightness defaults to Medium AI security,
independently of the power control. Changes from the physical dimmer are polled.

When a driver database is available, discovered device IDs and addresses are
saved. On startup the driver tries those addresses first and verifies the device
IDs before publishing fresh state; it then runs normal discovery to find new
devices or devices whose addresses changed. Cached addresses are tried
sequentially and an unreachable address can take up to three seconds. The
cache contains neither credentials nor switch state. Without a driver database,
discovery still works but the cache does not survive a restart.

Addresses are probed **one at a time** using python-kasa's unicast UDP discovery.
CIDR ranges omit network and broadcast addresses (except /31 and /32); explicit
start-end ranges include both endpoints. Overlapping ranges, explicit `hosts`,
and broadcast results are deduplicated. Up to 1024 unique range addresses are
allowed. Each nonresponding address may take up to three seconds, so a full
1024-address scan can take roughly 51 minutes plus device processing time;
devices appear as they are found. Subsequent
scans start after the previous scan completes plus `discovery_interval`.
The scan does not change devices, but unicast UDP responses and device traffic
must still be allowed between IAUT and the devices. Disabling broadcast with no
ranges or explicit hosts configured disables normal discovery, although cached
addresses are still tried on startup.

Alternatively, all configuration values in the kernel's driver entry are strings:

| Key | Default | Description |
|---|---|---|
| `target` | `255.255.255.255` | IPv4 discovery broadcast address. Set a subnet-specific broadcast if necessary. |
| `interface` | unset | Network interface name for discovery. |
| `hosts` | unset | Comma-separated IPv4 addresses to try directly as well as broadcast discovery. |
| `ranges` | unset | Comma-separated IPv4 CIDRs or inclusive start-end ranges, up to 1024 unique addresses. |
| `broadcast` | `true` | Set to `false` to skip broadcast discovery. |
| `dimming` | `false` | Set to `true` to expose compatible dimmers' brightness controls. |
| `discovery_interval` | `60` | Discovery interval in seconds, 10–86400. |
| `poll_interval` | `10` | State refresh interval in seconds, 2–3600. |
| `username`, `password` | unset | TP-Link account credentials for devices that require local authentication. Both must be supplied together. |

For example, the following config disables broadcast and scans a specific range
without requiring credentials:

```json
"config": {
  "broadcast": "false",
  "ranges": "192.168.1.1-192.168.1.254"
}
```

Some newer devices require TP-Link account credentials even though control is
local. In **Drivers → Configure**, enter the TP-Link account email and password.
Both fields are write-only and remain blank when the form is reopened; leave a
field blank to keep its existing value. To remove the login, select **Remove saved
TP-Link login** and save with both fields blank. Saving reconnects devices, but
does not verify that the credentials are correct; check the driver status and logs.

The form stores credentials **unencrypted** in the driver SQLite database, which
IAUT restricts to the host's service user. Use the HTTPS tunnel or a trusted LAN
when submitting them. Driver databases are not included in IAUT's kernel backup.
The driver does not intentionally log credentials; avoid dependency debug logs.

Saved form values for `broadcast`, `ranges`, `dimming`, `username`, and `password`
take precedence over boot-time driver config. Legacy credentials in the kernel
configuration remain there until removed manually; that file is also plaintext.
After saving a login in the form, remove any old credentials from that file and
protect or remove any copies or backups containing them.

Discovery sends local UDP broadcasts. Firewalls, separate VLANs, Docker bridge
networking, and WSL can block broadcast discovery or device traffic. Run the
driver where it can reach the devices; set `target`, `interface`, `hosts`, or `ranges`
where appropriate. An unreachable or unsupported device is logged and skipped;
the driver retries discovery. State updates are polled; a temporarily unreachable
device can show its last known state, and a failed command is reported as an
error. After a communication failure a command may already have taken effect,
so check the physical device before retrying.

Each device has a stable key derived from its python-kasa device ID. Standalone
devices advertise their MAC and Kasa ID for cross-driver deduplication. Separate
outlets do not advertise the shared power strip MAC, avoiding accidental merging.
The IAUT protocol currently does not expose per-device offline status; driver
logs and command errors report connection problems.

## Development

```sh
uv sync --locked --extra dev
.venv/bin/python -m unittest discover -s tests -v
.venv/bin/python -m grpc_tools.protoc -I proto --python_out=src --grpc_python_out=src proto/iaut/driver/v1/driver.proto
```

The checked-in protocol snapshot includes IAUT's driver configuration and database
support. Review and
regenerate bindings when updating the IAUT contract. Tests use fake devices and
never scan the local network or switch real equipment. IAUT's protocol checker
can also be run against `tests/fake_driver.py` with this repository's `.venv/bin`
on `PATH`; its simulator has the device ID
`kasa-80c7b21836293efb1815e2213c8dee03e3788e7d70ce9f732d6e96b9fd8b0b4d`
and writable IO `switch`. **Do not run the checker against a real switch unless
it is safe to change:** it sends a real command.

## License

This driver's own code is under the [MIT license](LICENSE). It needs
[python-kasa](https://github.com/python-kasa/python-kasa), which is
GPL-3.0-or-later. Anything you distribute that contains both, such as a container
image, must follow the GPL as a whole.
