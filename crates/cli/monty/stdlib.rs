//! Original MIT-licensed subsets for Monty. Only this fixed table supplies
//! sources; the synthetic filenames are for package semantics and tracebacks.
use monty_types::ModuleFile;

// Keep sorted: this order is also the checkpoint ABI.
pub const MODULES: &[(&str, &str)] = &[
    ("difflib", include_str!("stdlib/difflib.py")),
    ("enum", include_str!("stdlib/enum.py")),
    ("heapq", include_str!("stdlib/heapq.py")),
    ("shlex", include_str!("stdlib/shlex.py")),
    ("string", include_str!("stdlib/string.py")),
    ("textwrap", include_str!("stdlib/textwrap.py")),
    ("urllib", ""),
    ("urllib.parse", include_str!("stdlib/urllib_parse.py")),
    ("uuid", include_str!("stdlib/uuid.py")),
];

pub fn lookup(name: &str) -> Option<ModuleFile> {
    let &(name, source) = MODULES.iter().find(|(key, _)| *key == name)?;
    Some(ModuleFile {
        path: match name {
            "urllib" => "<cant>/urllib/__init__.py".into(),
            _ => format!("<cant>/{}.py", name.replace('.', "/")),
        },
        source: source.into(),
    })
}

#[test]
fn imports_are_exact_names_not_paths() {
    for name in [
        "../../../etc/passwd",
        "string.py",
        "urllib/parse",
        "urllib.request",
        "uuid.extra",
    ] {
        assert!(lookup(name).is_none());
    }
}
