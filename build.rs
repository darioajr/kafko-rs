//! Embeds build metadata (the Rust counterpart of the Go `-ldflags -X` vars).
//!
//! Each value can be overridden from the environment, which is what release
//! pipelines do: KAFKO_VERSION, KAFKO_COMMIT, KAFKO_BUILD_DATE.

use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=.git/HEAD");
    for var in [
        "KAFKO_VERSION",
        "KAFKO_COMMIT",
        "KAFKO_BUILD_DATE",
        "SOURCE_DATE_EPOCH",
    ] {
        println!("cargo:rerun-if-env-changed={var}");
    }

    let version = env_or("KAFKO_VERSION", || std::env::var("CARGO_PKG_VERSION").ok());
    let commit = env_or("KAFKO_COMMIT", || {
        run("git", &["rev-parse", "--short", "HEAD"])
    });
    let date = env_or("KAFKO_BUILD_DATE", || Some(build_date()));
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".into());
    let rustc_version = run(&rustc, &["--version"]).unwrap_or_else(|| "unknown".into());
    let target = std::env::var("TARGET").unwrap_or_else(|_| "unknown".into());

    println!(
        "cargo:rustc-env=KAFKO_VERSION={}",
        version.unwrap_or_else(|| "dev".into())
    );
    println!(
        "cargo:rustc-env=KAFKO_COMMIT={}",
        commit.unwrap_or_else(|| "none".into())
    );
    println!(
        "cargo:rustc-env=KAFKO_BUILD_DATE={}",
        date.unwrap_or_else(|| "unknown".into())
    );
    println!("cargo:rustc-env=KAFKO_RUSTC={rustc_version}");
    println!("cargo:rustc-env=KAFKO_TARGET={target}");
}

fn env_or(key: &str, fallback: impl FnOnce() -> Option<String>) -> Option<String> {
    match std::env::var(key) {
        Ok(v) if !v.is_empty() => Some(v),
        _ => fallback(),
    }
}

fn run(cmd: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(cmd).args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8(out.stdout).ok()?.trim().to_string();
    (!s.is_empty()).then_some(s)
}

/// RFC 3339 UTC timestamp, honouring SOURCE_DATE_EPOCH for reproducible builds.
fn build_date() -> String {
    let secs = std::env::var("SOURCE_DATE_EPOCH")
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0)
        });
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}

/// Howard Hinnant's days-from-epoch → (year, month, day).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}
