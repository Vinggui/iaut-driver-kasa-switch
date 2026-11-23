#!/usr/bin/env python3
"""Protocol-check harness that never contacts the network or a real device."""
from unittest.mock import AsyncMock

from fakes import FakeDevice
from iaut_kasa import driver, main

device = FakeDevice()
driver.Discover.discover = AsyncMock(return_value={device.host: device})
main.main()
