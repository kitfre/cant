"""Sequence comparison and line-oriented diffs. All diff outputs are lists."""

from collections import namedtuple

Match = namedtuple("Match", ["a", "b", "size"])


class SequenceMatcher:
    def __init__(self, isjunk=None, a="", b="", autojunk=True):
        self.isjunk = isjunk
        self.autojunk = autojunk
        self.set_seqs(a, b)

    def set_seqs(self, a, b):
        self.set_seq1(a)
        self.set_seq2(b)

    def set_seq1(self, a):
        self.a = a
        self._blocks = None

    def set_seq2(self, b):
        self.b = b
        self._blocks = None
        positions = {}
        for j, item in enumerate(b):
            positions.setdefault(item, []).append(j)
        self._junk = set()
        self._positions = {}
        for item, indices in positions.items():
            if self.isjunk is not None and self.isjunk(item):
                self._junk.add(item)
            elif not (self.autojunk and len(b) >= 200 and len(indices) > 1 + len(b) // 100):
                self._positions[item] = indices

    def find_longest_match(self, alo=0, ahi=None, blo=0, bhi=None):
        a, b = self.a, self.b
        if ahi is None:
            ahi = len(a)
        if bhi is None:
            bhi = len(b)
        # A run ending at (i, j) extends only the previous row's (j-1) run.
        row = {}
        x, y, size = alo, blo, 0
        for i in range(alo, ahi):
            previous = row
            row = {}
            for j in self._positions.get(a[i], []):
                if j < blo:
                    continue
                if j >= bhi:
                    break
                length = previous.get(j - 1, 0) + 1
                row[j] = length
                if length > size:
                    x, y, size = i + 1 - length, j + 1 - length, length
        # First include common popular elements, then adjacent matching junk.
        for junk in (False, True):
            while x > alo and y > blo and a[x - 1] == b[y - 1] and (b[y - 1] in self._junk) == junk:
                x -= 1
                y -= 1
                size += 1
            while (
                x + size < ahi
                and y + size < bhi
                and a[x + size] == b[y + size]
                and (b[y + size] in self._junk) == junk
            ):
                size += 1
        return Match(x, y, size)

    def get_matching_blocks(self):
        if self._blocks is not None:
            return self._blocks
        n, m = len(self.a), len(self.b)
        pending = [(0, n, 0, m)]
        matches = []
        while pending:
            left, right, start, stop = pending.pop()
            x, y, size = self.find_longest_match(left, right, start, stop)
            if not size:
                continue
            matches.append((x, y, size))
            if left < x and start < y:
                pending.append((left, x, start, y))
            if x + size < right and y + size < stop:
                pending.append((x + size, right, y + size, stop))
        blocks = []
        for x, y, size in sorted(matches):
            if blocks:
                i, j, length = blocks[-1]
                if i + length == x and j + length == y:
                    blocks[-1] = Match(i, j, length + size)
                    continue
            blocks.append(Match(x, y, size))
        blocks.append(Match(n, m, 0))
        self._blocks = blocks
        return blocks

    def get_opcodes(self):
        result = []
        i = j = 0
        for x, y, length in self.get_matching_blocks():
            if i != x or j != y:
                tag = "insert" if i == x else ("delete" if j == y else "replace")
                result.append((tag, i, x, j, y))
            if length:
                result.append(("equal", x, x + length, y, y + length))
            i, j = x + length, y + length
        return result

    def ratio(self):
        total = len(self.a) + len(self.b)
        return 2 * sum([m.size for m in self.get_matching_blocks()]) / total if total else 1.0

    def quick_ratio(self):
        counts = {}
        for item in self.b:
            counts[item] = counts.get(item, 0) + 1
        common = 0
        for item in self.a:
            if counts.get(item, 0):
                counts[item] -= 1
                common += 1
        total = len(self.a) + len(self.b)
        return 2 * common / total if total else 1.0


def get_close_matches(word, possibilities, n=3, cutoff=0.6):
    if n <= 0 or not 0 <= cutoff <= 1:
        raise ValueError("Expected n > 0 and 0 <= cutoff <= 1")
    matcher = SequenceMatcher(b=word)
    ranked = []
    for candidate in possibilities:
        matcher.set_seq1(candidate)
        if matcher.quick_ratio() >= cutoff:
            score = matcher.ratio()
            if score >= cutoff:
                ranked.append((score, candidate))
    return [word for score, word in sorted(ranked, reverse=True)[:n]]


def _hunks(a, b, n):
    # Changes within two context windows belong to one hunk.
    groups = []
    group = []
    end_a = end_b = 0
    for tag, i, x, j, y in SequenceMatcher(None, a, b).get_opcodes():
        if tag == "equal":
            continue
        if group and i - end_a > 2 * n:
            group.append(("equal", end_a, end_a + n, end_b, end_b + n))
            groups.append(group)
            group = []
        context = i - end_a if group else min(n, i)
        if context:
            group.append(("equal", i - context, i, j - context, j))
        group.append((tag, i, x, j, y))
        end_a, end_b = x, y
    if group:
        tail = min(n, len(a) - end_a)
        if tail:
            group.append(("equal", end_a, end_a + tail, end_b, end_b + tail))
        groups.append(group)
    return groups


def _span(start, end, unified):
    count = end - start
    label = str(start + 1 if count else start)
    if count != 1 and (count or unified):
        label += "," + str(count if unified else end)
    return label


def _diff(a, b, fromfile, tofile, fromfiledate, tofiledate, n, lineterm, unified):
    groups = _hunks(a, b, n)
    if not groups:
        return []
    old = ("--- " if unified else "*** ") + fromfile
    new = ("+++ " if unified else "--- ") + tofile
    if fromfiledate:
        old += "\t" + fromfiledate
    if tofiledate:
        new += "\t" + tofiledate
    out = [old + lineterm, new + lineterm]
    for group in groups:
        left = _span(group[0][1], group[-1][2], unified)
        right = _span(group[0][3], group[-1][4], unified)
        if unified:
            out.append("@@ -" + left + " +" + right + " @@" + lineterm)
            for tag, i, x, j, y in group:
                if tag == "equal":
                    out.extend([" " + line for line in a[i:x]])
                else:
                    out.extend(["-" + line for line in a[i:x]])
                    out.extend(["+" + line for line in b[j:y]])
        else:
            out.append("***************" + lineterm)
            out.append("*** " + left + " ****" + lineterm)
            if any(op[0] in ("replace", "delete") for op in group):
                for tag, i, x, j, y in group:
                    prefix = {"replace": "! ", "delete": "- "}.get(tag, "  ")
                    out.extend([prefix + line for line in a[i:x]])
            out.append("--- " + right + " ----" + lineterm)
            if any(op[0] in ("replace", "insert") for op in group):
                for tag, i, x, j, y in group:
                    prefix = {"replace": "! ", "insert": "+ "}.get(tag, "  ")
                    out.extend([prefix + line for line in b[j:y]])
    return out


def unified_diff(a, b, fromfile="", tofile="", fromfiledate="", tofiledate="", n=3, lineterm="\n"):
    return _diff(a, b, fromfile, tofile, fromfiledate, tofiledate, n, lineterm, True)


def context_diff(a, b, fromfile="", tofile="", fromfiledate="", tofiledate="", n=3, lineterm="\n"):
    return _diff(a, b, fromfile, tofile, fromfiledate, tofiledate, n, lineterm, False)


def ndiff(a, b, linejunk=None, charjunk=None):
    """Line diff with intraline hints for similar one-to-one replacements."""
    out = []
    for tag, i, x, j, y in SequenceMatcher(linejunk, a, b).get_opcodes():
        if tag == "equal":
            out.extend(["  " + line for line in a[i:x]])
            continue
        if x - i == 1 and y - j == 1:
            chars = SequenceMatcher(charjunk, a[i], b[j])
            if chars.ratio() >= 0.75:
                left = right = ""
                for op, p, q, r, s in chars.get_opcodes():
                    mark = {"equal": " ", "delete": "-", "insert": "+", "replace": "^"}[op]
                    left += mark * (q - p)
                    right += mark * (s - r)
                for line, marks in [("- " + a[i], left), ("+ " + b[j], right)]:
                    out.append(line)
                    if marks.rstrip():
                        out.append("? " + marks.rstrip() + "\n")
                continue
        out.extend(["- " + line for line in a[i:x]])
        out.extend(["+ " + line for line in b[j:y]])
    return out
