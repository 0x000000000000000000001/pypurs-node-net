# pypurs: raw
import ipaddress


def _as_addr_str(a):
    return a.address if hasattr(a, "address") else str(a)


class _BlockList:
    def __init__(self):
        self._entries: list = []
        self._rules: list[str] = []

    def addAddress(self, addr, ty="ipv4"):
        s = _as_addr_str(addr)
        ip = ipaddress.ip_address(s)
        self._entries.append(("addr", ip))
        self._rules.append(f"Address: {ty.upper()} {s}")

    def addRange(self, start, end, ty="ipv4"):
        s1 = _as_addr_str(start)
        s2 = _as_addr_str(end)
        self._entries.append(("range", ipaddress.ip_address(s1), ipaddress.ip_address(s2)))
        self._rules.append(f"Range: {s1}-{s2}")

    def addSubnet(self, net, prefix, ty="ipv4"):
        s = _as_addr_str(net)
        network = ipaddress.ip_network(f"{s}/{prefix}", strict=False)
        self._entries.append(("subnet", network))
        self._rules.append(f"Subnet: {network}")

    def check(self, addr, _ty="ipv4"):
        ip = ipaddress.ip_address(_as_addr_str(addr))
        for entry in self._entries:
            kind = entry[0]
            if kind == "addr" and ip == entry[1]:
                return True
            if kind == "range" and ip.version == entry[1].version and entry[1] <= ip <= entry[2]:
                return True
            if kind == "subnet" and ip.version == entry[1].version and ip in entry[1]:
                return True
        return False

    @property
    def rules(self):
        return list(self._rules)


def addAddressImpl(bl, addr, ty):
    bl.addAddress(addr, ty)


def addRangeImpl(bl, start, end, ty):
    bl.addRange(start, end, ty)


def addSubnetImpl(bl, net, prefix, ty):
    bl.addSubnet(net, prefix, ty)


def checkImpl(bl, addr, ty):
    return bl.check(addr, ty)


def rulesImpl(bl):
    return bl.rules
