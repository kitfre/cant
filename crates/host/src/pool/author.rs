//! Read only the operator's identity. Never load user configuration into a
//! repository command, or consult a checkout to resolve a user setting.
use super::{vcs::*, *};
use std::env;
use tokio::sync::OnceCell;

#[derive(Deserialize, PartialEq, Eq)]
pub(super) struct Author {
    pub name: String,
    pub email: String,
}

impl Author {
    fn validated(self) -> Option<Self> {
        let valid = |s: &str| {
            !s.trim().is_empty()
                && s.len() <= 256
                && !s.contains(['<', '>'])
                && !s.contains(char::is_control)
        };
        (valid(&self.name) && valid(&self.email)).then_some(self)
    }
}

fn jj_author(path: &Path) -> Option<Author> {
    #[derive(Deserialize)]
    struct Config {
        user: Author,
    }
    let bytes = metadata_bytes(&path.canonicalize().ok()?).ok()?;
    toml::from_slice::<Config>(&bytes).ok()?.user.validated()
}

async fn git_author(path: &Path) -> Option<Author> {
    // Resolve ordinary dotfile symlinks. Git would silently truncate at NUL.
    let path = path.canonicalize().ok()?;
    if metadata_bytes(&path).ok()?.contains(&0) {
        return None;
    }
    let args = [
        "config",
        "--file",
        string(&path).ok()?,
        "--no-includes",
        "--null",
        "--get-regexp",
        "^user[.](name|email)$",
    ];
    let output = run_as(Path::new("/"), Vcs::Git, &args, None)
        .await
        .ok()?
        .success()
        .ok()?;
    let (mut name, mut email) = (None, None);
    for item in output.split_terminator('\0') {
        match item.split_once('\n')? {
            ("user.name", value) => name = Some(value.to_owned()),
            ("user.email", value) => email = Some(value.to_owned()),
            _ => return None,
        }
    }
    Author {
        name: name?,
        email: email?,
    }
    .validated()
}

struct Operator {
    jj: Option<Author>,
    git: Option<Author>,
    fallback: Author,
}

impl Operator {
    async fn load() -> Self {
        let absolute = |key| {
            env::var_os(key)
                .map(PathBuf::from)
                .filter(|p| p.is_absolute())
        };
        let home = absolute("HOME");
        let config =
            absolute("XDG_CONFIG_HOME").or_else(|| home.as_ref().map(|p| p.join(".config")));
        let jj = config
            .as_ref()
            .and_then(|p| jj_author(&p.join("jj/config.toml")));
        let mut git = None;
        if let Some(home) = home {
            git = git_author(&home.join(".gitconfig")).await;
        }
        if let Some(config) = config.filter(|_| git.is_none()) {
            git = git_author(&config.join("git/config")).await;
        }
        Self {
            jj,
            git,
            fallback: Author {
                name: "Cant".into(),
                email: "pool@example.com".into(),
            },
        }
    }
}

// One stable pair per tool for the daemon lifetime, including staged operations.
// Never splice fields from two potentially different identities.
pub(super) async fn operator(vcs: Vcs) -> &'static Author {
    static OPERATOR: OnceCell<Operator> = OnceCell::const_new();
    let op = OPERATOR.get_or_init(Operator::load).await;
    match vcs {
        Vcs::Jj => op.jj.as_ref().or(op.git.as_ref()),
        Vcs::Git => op.git.as_ref().or(op.jj.as_ref()),
    }
    .unwrap_or(&op.fallback)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_identity_rejects_the_whole_pair() {
        for bad in ["", "  ", "A\0B", "A\n", "\u{80}", "A <B>", &"x".repeat(257)] {
            for (name, email) in [(bad, "demo@example.com"), ("Demo", bad)] {
                assert!(Author {
                    name: name.into(),
                    email: email.into()
                }
                .validated()
                .is_none());
            }
        }
    }
}
