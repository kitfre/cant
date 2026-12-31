"""Paragraph wrapping, with greedy word and simple hyphen breaks."""

import re


def dedent(text):
    lines = text.split("\n")
    margin = None
    for i, line in enumerate(lines):
        body = line.lstrip(" \t")
        if not body:
            lines[i] = ""
            continue
        prefix = line[: len(line) - len(body)]
        if margin is None:
            margin = prefix
        else:
            j = 0
            while j < min(len(margin), len(prefix)) and margin[j] == prefix[j]:
                j += 1
            margin = margin[:j]
    return "\n".join([line[len(margin or "") :] for line in lines])


def indent(text, prefix, predicate=None):
    lines = []
    for line in text.splitlines(True):
        include = line.strip() if predicate is None else predicate(line)
        lines.append(prefix + line if include else line)
    return "".join(lines)


def wrap(
    text,
    width=70,
    *,
    initial_indent="",
    subsequent_indent="",
    expand_tabs=True,
    replace_whitespace=True,
    break_long_words=True,
    drop_whitespace=True,
    break_on_hyphens=True,
    tabsize=8,
    max_lines=None,
    placeholder=" [...]",
):
    if width < 1:
        raise ValueError("width must be positive")
    if max_lines is not None:
        prefix = initial_indent if max_lines == 1 else subsequent_indent
        if len(prefix) + len(placeholder.lstrip()) > width:
            raise ValueError("placeholder too large for width")
    if expand_tabs:
        text = text.expandtabs(tabsize)
    if replace_whitespace:
        text = re.sub(r"[\t\n\r\f\v]", " ", text)
    chunks = re.findall(r"\s+|\S+", text)
    chunks.reverse()
    lines = []
    while chunks:
        prefix = subsequent_indent if lines else initial_indent
        space = max(1, width - len(prefix))
        line = []
        if lines and drop_whitespace and chunks[-1].isspace():
            chunks.pop()
        while chunks:
            chunk = chunks[-1]
            if len(chunk) > space:
                cut = chunk.rfind("-", 1, space) + 1 if break_on_hyphens else 0
                if not cut and break_long_words and space > 0 and len(chunk) > width - len(prefix):
                    cut = space
                if cut:
                    line.append(chunk[:cut])
                    chunks[-1] = chunk[cut:]
                elif not line:
                    line.append(chunks.pop())
                break
            line.append(chunks.pop())
            space -= len(chunk)
        if drop_whitespace and line and line[-1].isspace():
            line.pop()
        if not line:
            continue
        if (
            max_lines is not None
            and len(lines) + 1 >= max_lines
            and (any(s.strip() for s in chunks) or len(prefix + "".join(line)) > width)
        ):
            while line and (
                line[-1].isspace() or len(prefix + "".join(line) + placeholder) > width
            ):
                line.pop()
            if line:
                lines.append(prefix + "".join(line) + placeholder)
            elif lines and len(lines[-1].rstrip() + placeholder) <= width:
                lines[-1] = lines[-1].rstrip() + placeholder
            else:
                lines.append(prefix + placeholder.lstrip())
            break
        lines.append(prefix + "".join(line))
    return lines


def fill(text, width=70, **kwargs):
    return "\n".join(wrap(text, width, **kwargs))


def shorten(text, width, **kwargs):
    return fill(" ".join(text.split()), width, max_lines=1, **kwargs)
