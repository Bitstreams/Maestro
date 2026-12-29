//! Stamps the binary with a version derived from the Conventional-Commit history (see SPEC §2.7) plus the
//! git commit (+ `-dirty`), so `maestro --version` and the run log identify the exact build. Falls back to the
//! manifest version / `unknown` outside a git checkout.

use std::collections::HashMap;
use std::process::Command;

fn main() {
    let commit = git(&["rev-parse", "--short", "HEAD"]).unwrap_or_else(|| "unknown".into());
    let dirty = Command::new("git")
        .args(["diff", "--quiet", "HEAD"])
        .status()
        .map(|s| !s.success()) // non-zero exit = tracked changes vs HEAD
        .unwrap_or(false);
    let semver =
        derive_semver().unwrap_or_else(|| std::env::var("CARGO_PKG_VERSION").unwrap_or_else(|_| "0.0.0".into()));
    // Off the default branch, the branch name marks the build as a SemVer pre-release (SPEC §2.7).
    let branch = git(&["branch", "--show-current"]).filter(|branch| !branch.is_empty());
    let default = git(&["symbolic-ref", "refs/remotes/origin/HEAD"]);
    let semver = match (branch, default) {
        (Some(branch), Some(default)) if default != format!("refs/remotes/origin/{branch}") => {
            format!("{semver}-{}", branch.replace(|c: char| !c.is_ascii_alphanumeric() && c != '-', "-"))
        }
        _ => semver,
    };
    let suffix = if dirty { "-dirty" } else { "" };
    println!("cargo:rustc-env=MAESTRO_VERSION={semver} ({commit}{suffix})");

    // A shallow clone (CI's default fetch-depth) hides history, so the derived version would be wrong; surface it.
    if git(&["rev-parse", "--is-shallow-repository"]).as_deref() == Some("true") {
        println!("cargo:warning=shallow git clone: derived version may be incomplete; check out with fetch-depth: 0");
    }

    // Re-stamp when HEAD or the index moves (a new commit changes the derived version; staging affects -dirty).
    // Fresh release builds (deploys) always re-run, so the stamp is exact there.
    for f in ["HEAD", "index"] {
        if let Some(p) = git(&["rev-parse", "--git-path", f]) {
            println!("cargo:rerun-if-changed={p}");
        }
    }
}

/// Fold the first-parent history (oldest→newest) into a semver via Conventional-Commit rules. Each commit on
/// that line counts once, as the biggest change among the commits it brings in: breaking
/// (`!` or a `BREAKING CHANGE:` footer) bumps major, `feat` minor, `fix` patch; other types don't bump.
/// `None` outside a git checkout. See SPEC §2.7 for the exact mapping and caveats.
fn derive_semver() -> Option<String> {
    let mainline = git(&["rev-list", "--first-parent", "--reverse", "HEAD"])?;
    let out = Command::new("git").args(["log", "--format=%x1e%H %P%n%B"]).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let log = String::from_utf8_lossy(&out.stdout);
    let mut commits = HashMap::new();
    for record in log.split('\u{1e}').filter(|r| !r.trim().is_empty()) {
        let (hashes, msg) = record.split_once('\n')?;
        let mut hashes = hashes.split_whitespace();
        let hash = hashes.next()?;
        commits.insert(hash, (hashes.collect::<Vec<_>>(), msg));
    }
    let (mut major, mut minor, mut patch) = (0u64, 0u64, 0u64);
    for commit in mainline.lines() {
        let (mut breaking, mut feat, mut fix) = (false, false, false);
        let mut pending = vec![commit];
        while let Some(hash) = pending.pop() {
            let Some((parents, msg)) = commits.remove(hash) else {
                continue; // already counted
            };
            pending.extend(parents);
            let subject = msg.trim_start().lines().next().unwrap_or("");
            let Some((prefix, _)) = subject.split_once(':') else {
                continue; // not a conventional commit
            };
            breaking |= prefix.trim_end().ends_with('!')
                || msg.lines().any(|l| {
                    let t = l.trim_start();
                    t.starts_with("BREAKING CHANGE:") || t.starts_with("BREAKING-CHANGE:")
                });
            let kind = prefix.split(['(', '!']).next().unwrap_or("").trim().to_ascii_lowercase();
            feat |= kind == "feat";
            fix |= kind == "fix";
        }
        if breaking {
            major += 1;
            (minor, patch) = (0, 0);
        } else if feat {
            minor += 1;
            patch = 0;
        } else if fix {
            patch += 1;
        }
    }
    Some(format!("{major}.{minor}.{patch}"))
}

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    out.status.success().then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}
