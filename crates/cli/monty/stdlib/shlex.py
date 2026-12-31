"""Split shell words only: no expansions, operators or command execution."""


def quote(s):
    if s and all(c.isascii() and (c.isalnum() or c in "_@%+=:,./-") for c in s):
        return s
    return "'" + s.replace("'", "'\"'\"'") + "'"


def join(split_command):
    return " ".join([quote(s) for s in split_command])


def split(s, comments=False, posix=True):
    words = []
    word = []
    active = False
    delimiter = None
    i = 0
    while i < len(s):
        c = s[i]
        i += 1
        if delimiter is None and c in " \t\r\n":
            if active:
                words.append("".join(word))
                word = []
                active = False
            continue
        if delimiter is None and comments and c == "#":
            while i < len(s) and s[i] != "\n":
                i += 1
            continue
        if c == delimiter:
            delimiter = None
            if not posix:
                words.append("".join(word) + c)
                word = []
                active = False
            continue
        if delimiter is None and c in "'\"" and (posix or not active):
            delimiter = c
            active = True
            if not posix:
                word.append(c)
            continue
        if posix and delimiter != "'" and c == "\\":
            if i == len(s):
                raise ValueError("No escaped character")
            c = s[i]
            i += 1
            if delimiter and c not in '\\"':
                word.append("\\")
        word.append(c)
        active = True
    if delimiter:
        raise ValueError("No closing quotation")
    if active:
        words.append("".join(word))
    return words
