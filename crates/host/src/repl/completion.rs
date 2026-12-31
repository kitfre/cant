//! Reply-only suggestions. Discovery names, never signatures or source text.
use crate::config::GuestId;

const MAX_NAME_BYTES: usize = 128;

pub(super) fn names<'a>(guest: GuestId, bindings: impl Iterator<Item = &'a str>) -> Vec<String> {
    let separator = match guest {
        GuestId::Janet => '/',
        GuestId::Lua | GuestId::Monty | GuestId::PsychoScript => '.',
    };
    let identifier = |part: &str| {
        !part.is_empty()
            && part.bytes().enumerate().all(|(i, b)| {
                b.is_ascii_alphabetic()
                    || b == b'_'
                    || (b == b'$' && !matches!(guest, GuestId::Monty | GuestId::Lua))
                    || (i > 0 && (b.is_ascii_digit() || (b == b'-' && guest == GuestId::Janet)))
            })
    };
    bindings
        .filter(|name| name.len() <= MAX_NAME_BYTES && name.split(separator).all(identifier))
        .map(|name| guest.callable(name))
        .filter(|name| name.len() <= MAX_NAME_BYTES)
        .filter(|name| crate::pool::runtime::redact(name.clone()) == *name)
        .take(512)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_apply_to_the_callable_and_skip_unsafe_entries() {
        let long = "a".repeat(122);
        let paths = ["a()", "x..y", "x.1", "x.y\n", "x.é", &long, "x.y"];
        assert_eq!(
            names(GuestId::PsychoScript, paths.into_iter()),
            ["cant().x.y"]
        );
        assert_eq!(
            names(GuestId::Janet, ["tools/demo/read-many"].into_iter()),
            ["tools/demo/read-many"]
        );
        let many = (0..513)
            .map(|i| format!("demo.read_{i}"))
            .collect::<Vec<_>>();
        assert_eq!(
            names(GuestId::Monty, many.iter().map(String::as_str)),
            many[..512]
        );
    }
}
