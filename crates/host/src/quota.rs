//! Shared provider quota-exhaustion classifier used by both managed sessions
//! and pure sub-LM calls (`llm/ask`, `llm/map`).

use std::sync::LazyLock;

/// Protocol errors may wrap a provider diagnostic in transport details. In
/// assistant output accept only an error line, never a mention in prose.
pub(crate) fn is_quota_exhausted(error: Option<&str>, text: &str) -> bool {
    const DIAGNOSTIC: &str = concat!(
        r"(?:individual quota reached|quota[ _-](?:reached|exceeded|exhausted)|insufficient_quota|",
        r"(?:you (?:have )?)?exceeded your current quota|rate[ _-]limit[ _-](?:exceeded|reached)|",
        r"(?:\d+[- ]hour )?(?:third-party )?usage limit reached|you(?:'|’| ha)ve hit your usage limit|",
        r"too many requests|(?:http(?:/\d(?:\.\d)?)?|status(?: code)?|code|error)[\s\x22:=]+429)\b"
    );
    static PROTOCOL: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(&format!(
            r"(?i)\b{DIAGNOSTIC}|(?:^|:\s*)429\b|\(429\)\s*$|\busageLimitExceeded\b|\bresource_exhausted\b"
        ))
        .unwrap()
    });
    static WARNING: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(&format!(
            r"(?i)^(?:(?:⚠️?\s*|(?:api )?error:\s*){DIAGNOSTIC}(?:[.:!…,;].*|\s+too many requests)?|{DIAGNOSTIC}(?:\s+too many requests)?[.!…]*)$"
        ))
        .unwrap()
    });
    let line = text.trim();
    error.is_some_and(|e| PROTOCOL.is_match(e))
        || (line.len() <= 512 && !line.contains('\n') && WARNING.is_match(line))
}

#[cfg(test)]
mod tests {
    use super::is_quota_exhausted;

    #[test]
    fn quota_classifier_distinguishes_provider_lines_from_discussion() {
        for line in [
            "⚠ Individual quota reached...",
            "⚠ 5-hour third-party usage limit reached. Resets later.",
            "insufficient_quota",
            "Error: rate limit exceeded",
            "quota exceeded",
            "quota exhausted",
            "HTTP 429 Too Many Requests",
        ] {
            assert!(is_quota_exhausted(None, line), "{line}");
            assert!(is_quota_exhausted(Some(&format!("provider: {line}")), ""));
        }
        for error in [
            "agy ACP session/prompt: Resource exhausted (429)",
            "agy finished with status ERROR: model quota exceeded",
            "Provider quota exhausted",
            "RESOURCE_EXHAUSTED: try again later",
            "Codex turn failed: You’ve hit your usage limit",
            "Codex turn failed: 429 Too Many Requests",
            "Codex turn failed: 429",
        ] {
            assert!(is_quota_exhausted(Some(error), ""), "{error}");
        }
        for non_quota in [
            "invalid JSON schema",
            "authentication failed: 401 unauthorized",
            "timed out after 60s",
            "tool execution failed: exit status 1",
            "operation cancelled by user",
        ] {
            assert!(!is_quota_exhausted(Some(non_quota), ""), "{non_quota}");
        }
        for text in [
            "HTTP 429 is our retry case",
            "HTTP 429: the retry example is documented.",
            "Quota exceeded. I added a test for this message.",
            "Documented quota exceeded and rate limit exceeded.",
            "⚠ Test HTTP 429 handling",
            "Error: tests expected insufficient_quota",
            "Here is the output:\n⚠ Individual quota reached",
            "quota exceeded checks passed",
            "HTTP 4290",
        ] {
            assert!(!is_quota_exhausted(None, text), "{text}");
        }
    }
}
