"""Use Color = Enum('Color', 'RED BLUE') or annotate every class member:

    class Color(Enum):
        RED: int = auto()
        BLUE: int = auto()

Monty 1.7 rejects metaclasses and exposes neither class __dict__ nor dir.
Only annotations give the subclass hook a list of names in definition order.
Use Color.__members__ instead of class iteration or Color['RED']. IntEnum
and StrEnum compare like their values but cannot subclass built-in types.
"""


class auto:
    pass


def _populate(cls, entries):
    members = {}
    next_number = 1
    for name, value in entries:
        if name in members or not name.isidentifier():
            raise ValueError("Invalid or repeated member: " + name)
        if isinstance(value, auto):
            value = name.lower() if cls._kind == "str" else next_number
        if cls._kind == "int":
            value = int(value)
        if cls._kind == "str" and not isinstance(value, str):
            raise TypeError("Expected a string value")
        if isinstance(value, int):
            next_number = max(next_number, value + 1)
        member = None
        for item in members.values():
            if item.value == value:
                member = item
                break
        if member is None:
            member = object.__new__(cls)
            member.name = name
            member.value = value
        members[name] = member
        setattr(cls, name, member)
    cls.__members__ = members


class Enum:
    _kind = None

    def __init_subclass__(cls, entries=None):
        if entries is None:
            names = cls.__annotations__
            if not names:
                raise TypeError(
                    "Monty requires annotated members (RED: int = auto()) or Enum('Color', 'RED BLUE')"
                )
            entries = [(name, getattr(cls, name)) for name in names]
        _populate(cls, entries)

    def __new__(cls, value, names=None):
        if names is not None:
            if isinstance(names, str):
                names = names.replace(",", " ").split()
            if isinstance(names, dict):
                entries = names.items()
            else:
                entries = [(x, auto()) if isinstance(x, str) else x for x in names]
            return type(value, (cls,), {}, entries=entries)
        for member in cls.__members__.values():
            if member is value or member.value == value:
                return member
        raise ValueError("Invalid " + cls.__name__ + " value: " + repr(value))

    def __str__(self):
        if self._kind:
            return str(self.value)
        return type(self).__name__ + "." + self.name

    def __repr__(self):
        return "<" + type(self).__name__ + "." + self.name + ": " + repr(self.value) + ">"

    def __eq__(self, other):
        if not self._kind:
            return self is other
        if isinstance(other, Enum):
            return self._kind == other._kind and self.value == other.value
        return self.value == other

    def __hash__(self):
        return hash(self.value) if self._kind else hash(self.name)


class IntEnum(Enum, entries=()):
    _kind = "int"

    def __int__(self):
        return self.value


class StrEnum(Enum, entries=()):
    _kind = "str"


def unique(cls):
    for name, member in cls.__members__.items():
        if name != member.name:
            raise ValueError("Duplicate enum value: " + name + " aliases " + member.name)
    return cls
