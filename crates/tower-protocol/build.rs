use std::path::Path;
use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    // A missing git binary or a failing command both yield None, so the
    // build never depends on git being available.
    let out = Command::new("git")
        .args(args)
        .env("TZ", "UTC")
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn main() {
    let base = env!("CARGO_PKG_VERSION");
    // Builds without git or outside a checkout, such as from a source
    // archive, keep the package version.
    let commit = git(&["log", "-1", "--format=%cd %H", "--date=format-local:%Y%m%d"]);
    let version = match commit.as_deref().and_then(|c| c.split_once(' ')) {
        Some((date, hash))
            if hash.len() >= 8
                && git(&["describe", "--tags", "--exact-match", "HEAD"]).is_none() =>
        {
            format!("{base}+{date}.g{}", &hash[..8])
        }
        _ => base.to_owned(),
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
