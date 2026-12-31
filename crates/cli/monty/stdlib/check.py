import difflib
import enum
import heapq
import shlex
import string
import textwrap
import urllib.parse
import uuid
from enum import auto, unique
from urllib.parse import urlparse


@unique
class Mode(enum.StrEnum):
    FAST: str = auto()
    SLOW: str = "slow"


Color = enum.Enum("Color", "RED BLUE")
Code = enum.IntEnum("Code", {"OK": 200})
member = Color.BLUE
parsed = urlparse("https://example.com:8080/a;b?k=v#h")
template = string.Template("$$ ${who}")
matcher = difflib.SequenceMatcher(None, "abcd", "abxd")
identifier = uuid.uuid4()


def check():
    import pathlib
    import random
    import time

    assert 1 <= random.randint(1, 10) <= 10
    assert random.choice(["a", "b"]) in ["a", "b"]
    for blocked in [lambda: time.sleep(0), lambda: pathlib.Path("/etc/passwd").exists()]:
        try:
            blocked()
            assert False
        except PermissionError as exc:
            assert "OS calls are disabled" in str(exc)
    try:
        import nonexistent_pkg_xyz

        assert False, nonexistent_pkg_xyz
    except ModuleNotFoundError as exc:
        assert "nonexistent_pkg_xyz" in str(exc)
    try:
        import urllib.request as missing_submodule

        assert False, missing_submodule
    except ModuleNotFoundError:
        pass

    assert string.capwords("  hello WORLD") == "Hello World"
    assert len(string.printable) == 100 and string.digits in string.hexdigits
    assert template.substitute(who="guest") == "$ guest"
    assert template.safe_substitute({}) == "$ ${who}"

    mapping = string.Template("$mapping")
    assert mapping.substitute(mapping="ok") == "ok"
    assert mapping.safe_substitute({"mapping": "old"}, mapping="new") == "new"
    try:
        mapping.substitute({}, {})
        assert False
    except TypeError:
        pass

    assert textwrap.dedent("  a\n   b\n") == "a\n b\n"
    assert textwrap.indent("a\n\nb", "> ") == "> a\n\n> b"
    assert textwrap.shorten("one two three", 7, placeholder="...") == "one..."
    assert textwrap.wrap("a bb c", 4) == ["a bb", "c"]
    assert textwrap.fill("a bb c", 4) == "a bb\nc"

    words = ["echo", "", "a'b", "c d"]
    assert shlex.split(shlex.join(words)) == words and shlex.quote("a b") == "'a b'"

    h = [7, 4, 3]
    heapq.heapify(h)
    heapq.heappush(h, 1)
    assert heapq.heappushpop(h, 6) == 1 and heapq.heapreplace(h, 2) == 3
    assert heapq.heappop(h) == 2 and heapq.nsmallest(2, h) == [4, 6]
    assert heapq.nlargest(2, h) == [7, 6] and heapq.merge([1, 4], [2]) == [1, 2, 4]

    p = urllib.parse
    assert isinstance(parsed, p.ParseResult) and parsed.params == "b" and parsed.port == 8080
    assert p.urlunparse(parsed) == "https://example.com:8080/a;b?k=v#h"
    split = p.urlsplit(p.urljoin(parsed.geturl(), "../x"))
    assert isinstance(split, p.SplitResult) and p.urlunsplit(split) == "https://example.com:8080/x"
    assert (
        p.urlunsplit(("http", "", "//other.example.com/x", "", ""))
        == "http:////other.example.com/x"
    )
    assert p.urlunsplit(("", "", "//other.example.com/x", "", "")) == "////other.example.com/x"
    stripped = p.urlparse("https://example.com//other.example.com/x")._replace(netloc="").geturl()
    assert stripped == "https:////other.example.com/x" and not p.urlsplit(stripped).netloc
    assert p.urlunsplit(p.urlsplit("http:foo")) == "http:foo"
    assert p.unquote("a%20é", encoding="ascii", errors="replace") == "a é"
    assert p.unquote("é%C3%A9%zz") == "éé%zz" and p.unquote(b"\xc3%A9") == "é"
    assert p.quote("é /") == "%C3%A9%20/" and p.unquote("%C3%A9") == "é"
    assert p.quote_plus("a b") == "a+b" and p.unquote_plus("a+b") == "a b"
    q = p.urlencode({"k": ["a b", "/"]}, doseq=True)
    assert q == "k=a+b&k=%2F" and p.parse_qs(q) == {"k": ["a b", "/"]}
    assert p.parse_qsl(q) == [("k", "a b"), ("k", "/")]

    assert matcher.ratio() == matcher.quick_ratio() == 0.75
    assert matcher.get_matching_blocks()[0].size == 2 and matcher.get_opcodes()[1][0] == "replace"
    assert difflib.unified_diff(["a"], ["b"])[-2:] == ["-a", "+b"]
    assert difflib.context_diff(["a"], ["b"])[-1] == "! b"
    assert difflib.ndiff(["a"], ["b"]) == ["- a", "+ b"]
    assert difflib.get_close_matches("appel", ["apple", "orange"]) == ["apple"]

    assert identifier.__lt__(1) is NotImplemented
    assert identifier.version == 4 and uuid.UUID(str(identifier)) == identifier != uuid.uuid4()
    assert (
        str(uuid.uuid3(uuid.NAMESPACE_DNS, "example.com")) == "9073926b-929f-31c2-abc9-fad77ae3e8eb"
    )
    assert (
        str(uuid.uuid5(uuid.NAMESPACE_DNS, "example.com")) == "cfbff0d1-9375-5685-968c-48ce8b15ae17"
    )

    assert Mode.FAST == "fast" and Mode("slow") is Mode.SLOW and Code.OK == 200
    assert member is Color.BLUE and Color(2) is member and member.name == "BLUE"
    try:
        unique(enum.Enum("Alias", {"A": 1, "B": 1}))
        assert False
    except ValueError:
        pass
    return True


check()
