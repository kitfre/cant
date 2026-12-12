//! Read only immutable source records. Never invoke a guest printer or convert
//! a potentially cyclic guest value to JSON to recognize a preview.
use steel::SteelVal;

// A projection that adds fields is ordinary data; never hide those fields.
fn fields(row: &SteelVal) -> Option<usize> {
    let SteelVal::HashMapV(map) = row else {
        return None;
    };
    Some(map.len())
}

fn field<'a>(row: &'a SteelVal, key: &str) -> Option<&'a SteelVal> {
    let SteelVal::HashMapV(map) = row else {
        return None;
    };
    map.get(&SteelVal::StringV(key.into()))
}
fn text<'a>(row: &'a SteelVal, key: &str) -> Option<&'a str> {
    let SteelVal::StringV(s) = field(row, key)? else {
        return None;
    };
    Some(s.as_str())
}
fn number(row: &SteelVal, key: &str) -> Option<usize> {
    let SteelVal::IntV(n) = field(row, key)? else {
        return None;
    };
    usize::try_from(*n).ok()
}
fn limited(row: &SteelVal) -> Option<bool> {
    let SteelVal::BoolV(b) = field(row, "limitReached")? else {
        return None;
    };
    Some(*b)
}

/// Return None for a non-view (caller rolls back), stop as soon as the shared
/// printer budget is full. Line labels are generated, content is untrusted.
pub fn render(value: &SteelVal, mut line: impl FnMut(&str, &str) -> bool) -> Option<()> {
    if let SteelVal::ListV(rows) = value {
        let mut hits = rows.iter().peekable();
        let capped = limited(hits.peek()?)?;
        let mut previous = None;
        let mut last = 0;
        while let Some(hit) = hits.next() {
            let path = text(hit, "path")?;
            let n = number(hit, "line")?;
            let body = text(hit, "text")?;
            number(hit, "column")?;
            if limited(hit)? != capped {
                return None;
            }
            let context = match (fields(hit)?, field(hit, "before"), field(hit, "after")) {
                (5, None, None) => None,
                (7, Some(SteelVal::ListV(before)), Some(SteelVal::ListV(after))) => {
                    Some((before, after))
                }
                _ => return None,
            };
            if previous != Some(path) || n <= last {
                if !line(if capped { "[limit reached] " } else { "" }, path) {
                    break;
                }
                previous = Some(path);
                last = 0;
            }
            if let Some((before, _)) = context {
                let first = n.checked_sub(before.len())?;
                for (i, s) in before.iter().enumerate() {
                    let SteelVal::StringV(s) = s else { return None };
                    if first + i > last && !line(&format!("{:>5} · ", first + i), s) {
                        return Some(());
                    }
                }
            }
            if !line(&format!("{n:>5} │ "), body) {
                break;
            }
            last = n;
            // Give matching lines precedence over overlapping context windows.
            if let Some((_, after)) = context {
                let next = hits
                    .peek()
                    .filter(|h| text(h, "path") == Some(path))
                    .and_then(|h| number(h, "line"))
                    .unwrap_or(usize::MAX);
                for s in after.iter() {
                    if last + 1 >= next {
                        break;
                    }
                    let SteelVal::StringV(s) = s else { return None };
                    last += 1;
                    if !line(&format!("{last:>5} · "), s) {
                        return Some(());
                    }
                }
            }
        }
    } else if let Some(end) = number(value, "requestedEnd") {
        text(value, "sha256")?;
        let start = number(value, "startLine")?;
        let short = number(value, "endLine")? < end && field(value, "nextOffset").is_some();
        if !line(
            if short { "[byte limit reached] " } else { "" },
            text(value, "path")?,
        ) {
            return Some(());
        }
        for (i, s) in text(value, "text")?.split('\n').enumerate() {
            if !line(&format!("{:>5} │ ", start + i), s) {
                break;
            }
        }
    } else {
        let SteelVal::ListV(entries) = field(value, "entries")? else {
            return None;
        };
        if fields(value)? != 3 {
            return None;
        }
        let root = text(value, "path")?;
        if !line(
            if limited(value)? {
                "ls [limit reached] "
            } else {
                "ls "
            },
            root,
        ) {
            return Some(());
        }
        for entry in entries.iter() {
            let path = text(entry, "path")?;
            let relative = path
                .strip_prefix(root.trim_end_matches('/'))
                .and_then(|s| s.strip_prefix('/'))
                .unwrap_or(path);
            let prefix = match text(entry, "type")? {
                "directory" => "  d  ",
                "symlink" => "  l  ",
                _ => "     ",
            };
            if !line(prefix, relative) {
                break;
            }
        }
    }
    Some(())
}
