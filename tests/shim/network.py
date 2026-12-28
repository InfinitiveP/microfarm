STA_IF = 0


class WLAN:
    def __init__(self, _):
        self.ok = False

    def active(self, _=None):
        return True

    def connect(self, *_):
        self.ok = True

    def disconnect(self):
        self.ok = False

    def isconnected(self):
        return self.ok

    def ifconfig(self):
        return ("127.0.0.1",)
