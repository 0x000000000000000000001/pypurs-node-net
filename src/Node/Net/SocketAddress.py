# pypurs: raw


class _SocketAddress:
    def __init__(self, options=None):
        opts = options or {}
        fam = str(opts.get("family", "ipv4")).lower()
        self.family = fam
        default_addr = "::" if fam == "ipv6" else "127.0.0.1"
        self.address = opts.get("address", default_addr)
        self.port = int(opts.get("port", 0))
        self.flowLabel = (
            int(opts["flowLabel"]) if "flowLabel" in opts else (0 if fam == "ipv6" else None)
        )


def newImpl(options):
    return _SocketAddress(options)


def address(sa):
    return sa.address


def familyImpl(sa):
    return sa.family


def flowLabelImpl(sa):
    return sa.flowLabel


def port(sa):
    return sa.port
