//! Literal skill projection. The input bound also bounds parsing, output and
//! variant storage: each retained byte comes from the source at most once.
use super::{
    extract_markdown_body, is_slug, parse_skill_document, parse_strict_workbench, MAX_BYTES,
};
use std::collections::HashSet;

const PREFIX: &str = "<!--cant:";
const VERSION: &str = "<!--cant:skill-v1-->";

// Reserve the version declaration at the start of the body, not incidental
// examples elsewhere. A misplaced leading declaration must fail validation,
// not silently turn all its alternatives into ordinary text.
pub(super) fn is_template(source: &str) -> bool {
    extract_markdown_body(source)
        .is_some_and(|body| body.trim_start().starts_with("<!--cant:skill-"))
}

/// Render one complete SKILL.md without interpreting Markdown or performing I/O.
pub fn render(source: &str, language: &str) -> Result<String, String> {
    project(source, language)?.ok_or_else(|| format!("No {language} variant for skill"))
}

/// Missing language coverage is distinct from malformed template syntax.
pub(super) fn project(source: &str, language: &str) -> Result<Option<String>, String> {
    let mut covered = true;
    if !is_slug(language) {
        return Err("Invalid skill language ID".into());
    }
    if source.len() > MAX_BYTES {
        return Err("Skill exceeds 256 KiB".into());
    }
    if !is_template(source) {
        parse_skill_document(source).ok_or("Invalid SKILL.md")?;
        return Ok(Some(source.to_owned()));
    }
    parse_strict_workbench(source).ok_or("Expected a strict four-line skill header")?;
    let body = extract_markdown_body(source).ok_or("Missing skill body")?;
    let (version, mut rest) = body.split_once('\n').ok_or("Missing skill version line")?;
    if version.strip_suffix('\r').unwrap_or(version) != VERSION {
        return Err("Expected <!--cant:skill-v1--> on the first body line".into());
    }
    let mut output = source[..source.len() - body.len()].to_owned();
    let mut names = HashSet::new();
    while let Some((text, slot)) = rest.split_once(PREFIX) {
        output.push_str(text);
        let (tag, mut variants) = slot.split_once("-->").ok_or("Unclosed skill slot marker")?;
        let (name, mut id) = tag
            .strip_prefix("slot ")
            .and_then(|t| t.split_once(' '))
            .filter(|(name, _)| is_slug(name))
            .ok_or("Invalid skill slot marker")?;
        if !names.insert(name) {
            return Err(format!("Duplicate skill slot '{name}'"));
        }
        let mut seen = HashSet::new();
        loop {
            if !is_slug(id) || !seen.insert(id) {
                return Err(format!(
                    "Invalid or duplicate language in skill slot '{name}'"
                ));
            }
            let (literal, next) = variants.split_once(PREFIX).ok_or("Unclosed skill slot")?;
            if id == language {
                output.push_str(literal);
            }
            let (tag, tail) = next.split_once("-->").ok_or("Unclosed skill marker")?;
            if tag == "end" {
                covered &= seen.contains(language);
                rest = tail;
                break;
            }
            id = tag
                .strip_prefix("or ")
                .ok_or("Expected a skill alternative or end")?;
            variants = tail;
        }
    }
    output.push_str(rest);
    if !covered {
        return Ok(None);
    }
    if output.contains(PREFIX) || parse_strict_workbench(&output).is_none() {
        return Err("Invalid rendered skill".into());
    }
    Ok(Some(output))
}

#[cfg(test)]
mod tests {
    use super::*;
    const HEADER: &str = "---\nname: demo\ndescription: Small example\n---\n";
    fn template(body: &str) -> String {
        format!("{HEADER}{VERSION}\n{body}")
    }

    #[test]
    fn literal_selection_preserves_whitespace_and_ordinary_docs() {
        let source = template("Use <!--cant:slot invocation janet-->`(f 1)`<!--cant:or mock-->`f(1)`<!--cant:end-->.\n");
        for (language, body) in [("janet", "Use `(f 1)`.\n"), ("mock", "Use `f(1)`.\n")] {
            assert_eq!(
                render(&source, language).unwrap(),
                format!("{HEADER}{body}")
            );
        }
        let literal = format!("{HEADER}{{{{name}}}}\r\n{{{{{{{{");
        assert_eq!(render(&literal, "other").unwrap(), literal);
        let example = format!(
            "{HEADER}Example: `{VERSION}`\n<!--cant:slot sample janet-->text<!--cant:end-->"
        );
        assert_eq!(render(&example, "mock").unwrap(), example);
        let doc = template("α<!--cant:slot fence-1 janet-->```janet\n  1\n```<!--cant:end-->β<!--cant:slot tail janet--> <!--cant:end-->");
        assert_eq!(
            render(&doc, "janet").unwrap(),
            format!("{HEADER}α```janet\n  1\n```β ")
        );
    }

    #[test]
    fn invalid_sources_and_projections_never_fall_back() {
        for body in [
            "<!--cant:slot x janet--> \n<!--cant:end-->",
            "a<!--cant:slot x mock-->b<!--cant:end-->",
            "a<!--cant:slot x janet-->b<!--cant:or mock-->c<!--cant:or mock-->d<!--cant:end-->",
            "a<!--cant:slot x janet-->b<!--cant:end--><!--cant:slot x janet-->c<!--cant:end-->",
            "a<!--cant:slot x janet-->b<!--cant:slot y janet-->c<!--cant:end-->",
            "a<!--cant:slot X janet-->b<!--cant:end-->",
            "a<!--cant:slot x janet-->b",
            "a<!--cant:end-->",
            "a<!--cant:skill-v1-->",
            "a<!--cant:slot x janet-->b<!--cant:or ../bad-->c<!--cant:end-->",
            "a<!--cant:bad-->",
            "a<!--cant:slot x janet-->b<!--cant:end",
            "<!--ca<!--cant:slot x janet-->nt:<!--cant:end-->",
        ] {
            assert!(render(&template(body), "janet").is_err(), "{body}");
        }
        for source in [
            format!("{HEADER}\n{VERSION}\nx"),
            template("x").replace("skill-v1", "skill-v2"),
            template(&"x".repeat(MAX_BYTES)),
            template("x").replace("name: demo", "name: ../bad"),
        ] {
            assert!(render(&source, "janet").is_err());
        }
    }
}
