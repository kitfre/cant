"""UUIDs for identifiers, not secrets. uuid4 uses Monty's pseudorandom generator."""

import hashlib
import random

_to_int = int
_to_bytes = bytes


class UUID:
    def __init__(self, hex=None, bytes=None, bytes_le=None, fields=None, int=None, version=None):
        if sum([v is not None for v in (hex, bytes, bytes_le, fields, int)]) != 1:
            raise TypeError("Specify exactly one UUID representation")
        if bytes_le is not None:
            bytes = bytes_le[:4][::-1] + bytes_le[4:6][::-1] + bytes_le[6:8][::-1] + bytes_le[8:]
        if bytes is not None:
            if len(bytes) != 16:
                raise ValueError("Expected 16 bytes")
            hex = bytes.hex()
        if fields is not None:
            if len(fields) != 6:
                raise ValueError("Expected 6 fields")
            int = 0
            for value, width in zip(fields, (32, 16, 16, 8, 8, 48)):
                if not 0 <= value < (1 << width):
                    raise ValueError("UUID field out of range")
                int = (int << width) | value
        if hex is not None:
            raw = hex.removeprefix("urn:uuid:").strip("{}").replace("-", "").lower()
            if len(raw) != 32 or not all(c in "0123456789abcdef" for c in raw):
                raise ValueError("Invalid UUID string")
            int = _to_int(raw, 16)
        if not 0 <= int < (1 << 128):
            raise ValueError("UUID out of range")
        if version is not None:
            if not 1 <= version <= 8:
                raise ValueError("Invalid UUID version")
            int = (int & ~((15 << 76) | (3 << 62))) | (version << 76) | (2 << 62)
        self.int = int
        self.hex = f"{int:032x}"
        self.bytes = _to_bytes.fromhex(self.hex)
        data = self.bytes
        self.bytes_le = data[:4][::-1] + data[4:6][::-1] + data[6:8][::-1] + data[8:]
        self.fields = (
            int >> 96,
            int >> 80 & 65535,
            int >> 64 & 65535,
            data[8],
            data[9],
            int & ((1 << 48) - 1),
        )
        self.version = (int >> 76) & 15 if data[8] >> 6 == 2 else None
        self.urn = "urn:uuid:" + str(self)

    def __str__(self):
        h = self.hex
        return "-".join([h[:8], h[8:12], h[12:16], h[16:20], h[20:]])

    def __repr__(self):
        return "UUID('" + str(self) + "')"

    def __eq__(self, other):
        return isinstance(other, UUID) and self.int == other.int

    def __lt__(self, other):
        if not isinstance(other, UUID):
            return NotImplemented
        return self.int < other.int

    def __hash__(self):
        return hash(self.int)

    def __int__(self):
        return self.int


def uuid4():
    return UUID(bytes=random.Random().randbytes(16), version=4)


def uuid3(namespace, name):
    data = namespace.bytes + name.encode("utf-8")
    return UUID(bytes=hashlib.md5(data).digest(), version=3)


def uuid5(namespace, name):
    data = namespace.bytes + name.encode("utf-8")
    return UUID(bytes=hashlib.sha1(data).digest()[:16], version=5)


NAMESPACE_DNS = UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
NAMESPACE_URL = UUID("6ba7b811-9dad-11d1-80b4-00c04fd430c8")
NAMESPACE_OID = UUID("6ba7b812-9dad-11d1-80b4-00c04fd430c8")
NAMESPACE_X500 = UUID("6ba7b814-9dad-11d1-80b4-00c04fd430c8")
