use std::path::Path;
use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn main() {
    let base = std::env::var("CARGO_PKG_VERSION").unwrap();
    let version = match git(&["rev-parse", "--short=12", "HEAD"]) {
        // Builds outside a git checkout, such as from a source archive, keep
        // the package version.
        None => base,
        Some(_) if git(&["describe", "--tags", "--exact-match", "HEAD"]).is_some() => base,
        Some(hash) => format!("{base}+g{hash}"),
    };
    println!("cargo:rustc-env=TOWER_VERSION={version}");

    // Rerun when HEAD moves to another commit or a tag is created.
    let mut watched = vec![
        "HEAD".to_owned(),
        "packed-refs".to_owned(),
        "refs/tags".to_owned(),
    ];
    if let Some(head_ref) = git(&["symbolic-ref", "-q", "HEAD"]) {
        watched.push(head_ref);
    }
    for path in watched {
        if let Some(path) = git(&["rev-parse", "--path-format=absolute", "--git-path", &path])
            && Path::new(&path).exists()
        {
            println!("cargo:rerun-if-changed={path}");
        }
    }
}
