from kasa.device_type import DeviceType
from kasa.feature import Feature


class FakeDevice:
    def __init__(self, identity="plug-1", host="192.0.2.10", device_type=DeviceType.Plug):
        self.device_id = identity
        self.host = host
        self.device_type = device_type
        self.alias = identity
        self.model = "Test switch"
        self.mac = "aa:bb:cc:dd:ee:01"
        self.is_on = False
        self.children = []
        self.calls = []
        self.update_error = None
        self.apply_command = True
        self.disconnected = False
        self.brightness = 50
        self.brightness_turns_on = True
        self.features = {}
        if device_type == DeviceType.Dimmer:
            self.features["brightness"] = Feature(
                device=self, id="brightness", name="Brightness", type=Feature.Type.Number,
                attribute_getter="brightness", attribute_setter="set_brightness", range_getter=lambda: (0, 100),
            )

    async def update(self):
        if self.update_error:
            raise self.update_error

    async def turn_on(self):
        self.calls.append("on")
        if self.apply_command:
            self.is_on = True

    async def turn_off(self):
        self.calls.append("off")
        if self.apply_command:
            self.is_on = False

    async def set_brightness(self, value):
        self.calls.append(("brightness", value))
        if self.apply_command:
            if value == 0:
                self.is_on = False
            else:
                self.brightness = value
                if self.brightness_turns_on:
                    self.is_on = True

    async def disconnect(self):
        self.disconnected = True
