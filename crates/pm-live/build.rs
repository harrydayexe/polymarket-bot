//! Puts the git commit the binary is built from in `PMLIVE_CODE_VERSION`: the SHA, with
//! `-dirty` if the Rust sources differ from it, or `unknown` outside a git checkout.

use std::{path::Path, process::Command};

/// What the binary is built from, relative to the repository root.
const SOURCES: [&str; 3] = ["crates", "Cargo.toml", "Cargo.lock"];

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .args(["-C", "../.."])
        .args(args)
        .output()
        .ok()?;
    let text = String::from_utf8(output.stdout).ok()?;
    output.status.success().then(|| text.trim().to_owned())
}

fn main() {
    let version = git(&["rev-parse", "HEAD"]).map_or_else(
        || "unknown".to_owned(),
        |sha| {
            let mut args = vec!["status", "--porcelain", "--"];
            args.extend(SOURCES);
            // A failed `status` is not known to be clean.
            let dirty = git(&args).is_none_or(|changes| !changes.is_empty());
            format!("{sha}{}", if dirty { "-dirty" } else { "" })
        },
    );
    println!("cargo::rustc-env=PMLIVE_CODE_VERSION={version}");
    for source in SOURCES {
        println!("cargo::rerun-if-changed=../../{source}");
    }
    // A commit or checkout changes these without touching the sources.
    for name in ["HEAD", "logs/HEAD"] {
        if let Some(path) = git(&["rev-parse", "--path-format=absolute", "--git-path", name])
            && Path::new(&path).exists()
        {
            println!("cargo::rerun-if-changed={path}");
        }
    }
}
