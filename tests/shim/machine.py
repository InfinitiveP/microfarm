import threading

ANALOG = {34: 0.4, 35: 0.55}     # частка від 3.3 В на входах АЦП
PINS = {4: 1}


class Pin:
    IN, OUT, PULL_UP = 0, 1, 2

    def __init__(self, n, mode=None, pull=None, value=None):
        self.n, self.history = n, []
        if value is not None:
            PINS[n] = value

    def value(self, v=None):
        if v is None:
            return PINS.get(self.n, 0)
        if v != PINS.get(self.n):
            self.history.append(v)
        PINS[self.n] = v


class ADC:
    ATTN_11DB = 3

    def __init__(self, pin, atten=None):
        self.n = pin.n

    def read_u16(self):
        return int(ANALOG[self.n] * 65535)


class I2C:
    def __init__(self, *a, **k):
        raise OSError("OLED не підключено")


class Timer:
    ONE_SHOT = 0

    def __init__(self, n):
        self.t = None

    def init(self, mode, period, callback):
        if self.t:
            self.t.cancel()
        self.t = threading.Timer(period / 1000, callback, [self])
        self.t.daemon = True
        self.t.start()
