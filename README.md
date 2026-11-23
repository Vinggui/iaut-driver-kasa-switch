# IAUT Kasa switch driver

A separate-process IAUT v1 driver using [python-kasa](https://github.com/python-kasa/python-kasa)
to discover and control supported TP-Link Kasa plugs, wall switches, dimmers,
and individual power-strip outlets on the local network. It controls power
on/off; dimming, energy readings, setup, and firmware updates are not implemented.
Device/model support depends on python-kasa and the device's firmware.

This driver has been tested with simulated devices, not physical hardware.
python-kasa 0.12.0 is a GPL-3.0-or-later dependency; review its license before
redistribution.

## Install

Requires Python 3.11 or newer on the IAUT host. From this repository:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install .
```

In the existing IAUT kernel configuration's `drivers` array, add an entry like
this, replacing the executable path with the absolute path on your machine:

```json
{
  "id": "kasa",
  "cmd": "/home/gladosvm/iaut-driver-kasa-switch/.venv/bin/iaut-driver-kasa-switch",
  "enabled": true,
  "source": "local",
  "config": {}
}
```

Restart IAUT. The driver discovers devices automatically; an administrator can
review and add them with **+** on the Devices page. Confirm that a switch
controls the intended device before using it in an automation. Switches default
to Medium AI security; an administrator can change the policy in IAUT.

## Configuration

All configuration values in the driver entry are strings:

| Key | Default | Description |
|---|---|---|
| `target` | `255.255.255.255` | IPv4 discovery broadcast address. Set a subnet-specific broadcast if necessary. |
| `interface` | unset | Network interface name for discovery. |
| `hosts` | unset | Comma-separated IPv4 addresses to try directly as well as broadcast discovery. |
| `discovery_interval` | `60` | Discovery interval in seconds, 10–86400. |
| `poll_interval` | `10` | State refresh interval in seconds, 2–3600. |
| `username`, `password` | unset | TP-Link account credentials for devices that require local authentication. Both must be supplied together. |

For example, the following config supplies static device addresses without
requiring credentials:

```json
"config": {
  "target": "192.168.1.255",
  "hosts": "192.168.1.20,192.168.1.21"
}
```

Some newer devices require TP-Link account credentials even though control is
local. If needed, add `username` and `password` to the private driver config.
The kernel configuration stores these values as **plaintext**: restrict access
to that file (for example `chmod 600`) and do not commit or share it. The driver
does not intentionally log credentials. The dependency may have its own logging
and network behavior; avoid enabling debug logs with sensitive devices.

Discovery sends local UDP broadcasts. Firewalls, separate VLANs, Docker bridge
networking, and WSL can block broadcast discovery or device traffic. Run the
driver where it can reach the devices; set `target`, `interface`, or `hosts`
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
.venv/bin/python -m pip install -e '.[dev]'
.venv/bin/python -m unittest discover -s tests -v
.venv/bin/python -m grpc_tools.protoc -I proto --python_out=src --grpc_python_out=src proto/iaut/driver/v1/driver.proto
```

The checked-in protocol snapshot comes from IAUT commit `3ec3389`. Review and
regenerate bindings when updating the IAUT contract. Tests use fake devices and
never scan the local network or switch real equipment. IAUT's protocol checker
can also be run against `tests/fake_driver.py` with this repository's `.venv/bin`
on `PATH`; its simulator has the device ID
`kasa-80c7b21836293efb1815e2213c8dee03e3788e7d70ce9f732d6e96b9fd8b0b4d`
and writable IO `switch`. **Do not run the checker against a real switch unless
it is safe to change:** it sends a real command.
