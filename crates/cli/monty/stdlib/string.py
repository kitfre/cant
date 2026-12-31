import re

ascii_lowercase = "abcdefghijklmnopqrstuvwxyz"
ascii_uppercase = ascii_lowercase.upper()
ascii_letters = ascii_lowercase + ascii_uppercase
digits = "0123456789"
hexdigits = digits + "abcdefABCDEF"
octdigits = "01234567"
punctuation = "!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~"
whitespace = " \t\n\r\v\f"
printable = digits + ascii_letters + punctuation + whitespace


def capwords(s, sep=None):
    joiner = " " if sep is None else sep
    return joiner.join([word.capitalize() for word in s.split(sep)])


class Template:
    def __init__(self, template):
        self.template = template

    def substitute(self, *args, **kws):
        return self._render(args, kws, False)

    def safe_substitute(self, *args, **kws):
        return self._render(args, kws, True)

    def _render(self, args, kws, safe):
        if len(args) > 1:
            raise TypeError("Expected at most one positional mapping")
        mapping = args[0] if args else None
        text = self.template
        parts = []
        start = 0
        for match in re.finditer(
            r"\$(?:\$|[a-zA-Z_][a-zA-Z_0-9]*|\{[a-zA-Z_][a-zA-Z_0-9]*\})?", text
        ):
            parts.append(text[start : match.start()])
            token = match.group(0)
            if token == "$$":
                parts.append("$")
            elif token == "$":
                if not safe:
                    raise ValueError("Invalid placeholder at offset " + str(match.start()))
                parts.append(token)
            else:
                key = token[1:].strip("{}")
                if key in kws:
                    parts.append(str(kws[key]))
                elif mapping is not None and key in mapping:
                    parts.append(str(mapping[key]))
                elif safe:
                    parts.append(token)
                else:
                    raise KeyError(key)
            start = match.end()
        parts.append(text[start:])
        return "".join(parts)
