# pypurs: raw
import ipaddress


def isIPImpl(s):
    if not isinstance(s, str):
        return 0
    try:
        ip = ipaddress.ip_address(s)
        return 4 if ip.version == 4 else 6
    except ValueError:
        return 0


def isIPv4(s):
    return isIPImpl(s) == 4


def isIPv6(s):
    return isIPImpl(s) == 6
