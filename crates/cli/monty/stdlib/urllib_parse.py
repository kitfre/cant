"""Text URL components and query strings. Parsing does not validate or fetch URLs."""

import re


class _Result:
    def __init__(self, scheme, netloc, path, query, fragment):
        self.scheme = scheme
        self.netloc = netloc
        self.path = path
        self.query = query
        self.fragment = fragment
        auth, at, host = netloc.rpartition("@")
        user, colon, password = auth.partition(":")
        self.username = user if at else None
        self.password = password if colon else None
        if host.startswith("["):
            host, bracket, tail = host[1:].partition("]")
            if not bracket or (tail and not tail.startswith(":")):
                raise ValueError("Invalid bracketed host")
            port = tail[1:]
        else:
            host, colon, port = host.partition(":")
        self.hostname = host.lower() or None
        self.port = None
        if port:
            if not port.isascii() or not port.isdigit() or int(port) > 65535:
                raise ValueError("Invalid port")
            self.port = int(port)

    def __iter__(self):
        return iter(self._parts())

    def __getitem__(self, index):
        return self._parts()[index]

    def __eq__(self, other):
        if isinstance(other, _Result):
            other = other._parts()
        return self._parts() == other

    def _parts(self):
        return tuple([getattr(self, key) for key in self._fields])

    def _asdict(self):
        return dict(zip(self._fields, self._parts()))

    def _replace(self, **kwargs):
        data = self._asdict()
        data.update(kwargs)
        return type(self)(**data)


class SplitResult(_Result):
    _fields = ("scheme", "netloc", "path", "query", "fragment")

    def geturl(self):
        return urlunsplit(self)


class ParseResult(_Result):
    _fields = ("scheme", "netloc", "path", "params", "query", "fragment")

    def __init__(self, scheme, netloc, path, params, query, fragment):
        _Result.__init__(self, scheme, netloc, path, query, fragment)
        self.params = params

    def geturl(self):
        return urlunparse(self)


_hierarchical = ("http", "https", "ftp", "file", "ws", "wss", "sftp", "rtsp", "gopher")


def urlsplit(url, scheme="", allow_fragments=True):
    url = url.lstrip().replace("\t", "").replace("\n", "").replace("\r", "")
    first, colon, rest = url.partition(":")
    if colon and re.fullmatch(r"[A-Za-z][A-Za-z0-9+.\-]*", first):
        scheme = first.lower()
        url = rest
    fragment = ""
    if allow_fragments:
        url, _marker, fragment = url.partition("#")
    path, _marker, query = url.partition("?")
    netloc = ""
    if path.startswith("//"):
        netloc, slash, tail = path[2:].partition("/")
        path = slash + tail
    return SplitResult(scheme.lower(), netloc, path, query, fragment)


def urlparse(url, scheme="", allow_fragments=True):
    scheme, netloc, path, query, fragment = urlsplit(url, scheme, allow_fragments)
    params = ""
    if scheme in ("", "http", "https", "ftp", "rtsp", "sip", "sips"):
        parent, slash, leaf = path.rpartition("/")
        leaf, _marker, params = leaf.partition(";")
        path = parent + slash + leaf
    return ParseResult(scheme, netloc, path, params, query, fragment)


def urlunsplit(components):
    scheme, netloc, path, query, fragment = components
    result = scheme + ":" if scheme else ""
    # Keep an empty authority explicit when the path itself begins with //.
    if netloc or (scheme in _hierarchical and (not path or path.startswith("/"))):
        result += "//" + netloc
        if path and not path.startswith("/"):
            result += "/"
    elif not scheme and path.startswith("//"):
        result += "//"
    result += path
    if query:
        result += "?" + query
    if fragment:
        result += "#" + fragment
    return result


def urlunparse(components):
    scheme, netloc, path, params, query, fragment = components
    if params:
        path += ";" + params
    return urlunsplit((scheme, netloc, path, query, fragment))


def urljoin(base, url, allow_fragments=True):
    if not base or not url:
        return url or base
    origin = urlsplit(base, allow_fragments=allow_fragments)
    scheme, host, path, query, fragment = urlsplit(url, origin.scheme, allow_fragments)
    if scheme != origin.scheme or (scheme and scheme not in _hierarchical):
        return url
    if host:
        return urlunsplit((scheme, host, path, query, fragment))
    if not path:
        path = origin.path
        if "?" not in url.partition("#")[0]:
            query = origin.query
    else:
        if not path.startswith("/"):
            parent, slash, _leaf = origin.path.rpartition("/")
            path = parent + (slash or ("/" if origin.netloc else "")) + path
        parts = path.split("/")
        resolved = []
        for part in parts:
            if part == "..":
                if resolved and resolved != [""]:
                    resolved.pop()
            elif part != ".":
                resolved.append(part)
        if parts[-1] in (".", ".."):
            resolved.append("")
        path = "/".join(resolved) or "/"
    return urlunsplit((scheme, origin.netloc, path, query, fragment))


_safe = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.~"
_hex = "0123456789abcdefABCDEF"


def quote(string, safe="/", encoding=None, errors=None):
    if isinstance(string, bytes):
        if encoding or errors:
            raise TypeError("Cannot encode bytes")
        data = string
    else:
        data = string.encode(encoding or "utf-8", errors or "strict")
    if isinstance(safe, bytes):
        safe = safe.decode("ascii", "ignore")
    allowed = _safe + safe
    return "".join([chr(b) if b < 128 and chr(b) in allowed else f"%{b:02X}" for b in data])


def quote_plus(string, safe="", encoding=None, errors=None):
    space = b" " if isinstance(safe, bytes) else " "
    return quote(string, safe + space, encoding, errors).replace(" ", "+")


def unquote(string, encoding="utf-8", errors="replace"):
    if not isinstance(string, bytes):
        # Literal text is already decoded. Only consecutive escapes form bytes.
        parts = []
        start = 0
        for match in re.finditer(r"(?:%[0-9a-fA-F]{2})+", string):
            parts.append(string[start : match.start()])
            run = bytes.fromhex(match.group(0).replace("%", ""))
            parts.append(run.decode(encoding, errors))
            start = match.end()
        parts.append(string[start:])
        return "".join(parts)

    # Binary input can mix literal and escaped bytes in one encoded character.
    data = string
    out = []
    i = 0
    while i < len(data):
        if (
            data[i] == 37
            and i + 2 < len(data)
            and chr(data[i + 1]) in _hex
            and chr(data[i + 2]) in _hex
        ):
            out.append(int(data[i + 1 : i + 3].decode(), 16))
            i += 3
        else:
            out.append(data[i])
            i += 1
    return bytes(out).decode(encoding, errors)


def unquote_plus(string, encoding="utf-8", errors="replace"):
    return unquote(string.replace("+", " "), encoding, errors)


def urlencode(query, doseq=False, safe="", encoding=None, errors=None, quote_via=quote_plus):
    def encode(item):
        if isinstance(item, bytes):
            return quote_via(item, safe)
        return quote_via(str(item), safe, encoding, errors)

    pairs = query.items() if isinstance(query, dict) else query
    fields = []
    for key, value in pairs:
        name = encode(key)
        values = value if doseq and isinstance(value, (list, tuple)) else [value]
        for item in values:
            fields.append(name + "=" + encode(item))
    return "&".join(fields)


def parse_qsl(
    qs,
    keep_blank_values=False,
    strict_parsing=False,
    encoding="utf-8",
    errors="replace",
    max_num_fields=None,
    separator="&",
):
    result = []
    if not separator:
        raise ValueError("Expected a nonempty separator")
    if not qs:
        return result
    if max_num_fields is not None and qs.count(separator) + 1 > max_num_fields:
        raise ValueError("Max number of fields exceeded")
    for field in qs.split(separator):
        key, equals, value = field.partition("=")
        if not equals and strict_parsing:
            raise ValueError("Invalid query field: " + field)
        if field and (value or keep_blank_values):
            result.append(
                (unquote_plus(key, encoding, errors), unquote_plus(value, encoding, errors))
            )
    return result


def parse_qs(qs, *args, **kwargs):
    result = {}
    for key, value in parse_qsl(qs, *args, **kwargs):
        result.setdefault(key, []).append(value)
    return result
