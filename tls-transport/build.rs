use std::{env, fs, path::Path, process::Command};

fn main() {
    // All four measurements (binary, redis-rs, rustls, provider) must come
    // from the benchmark's lockfile and toolchain used for this build.
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../Cargo.lock");
    println!("cargo:rerun-if-changed={}", path.display());
    let lock = fs::read_to_string(path).expect("benchmark Cargo.lock");
    for (name, key) in [
        ("rustls", "RUSTLS"),
        ("redis", "REDIS_CLIENT"),
        ("ring", "RING"),
        ("aws-lc-rs", "AWS_LC"),
    ] {
        let version = lock
            .split("[[package]]")
            .find_map(|s| {
                let mut lines = s.trim_start().lines();
                if lines.next()? != format!("name = \"{name}\"") {
                    return None;
                }
                lines
                    .next()?
                    .strip_prefix("version = \"")?
                    .strip_suffix('"')
            })
            .expect("locked TLS dependency");
        println!("cargo:rustc-env=BENCH_{key}={version}");
    }
    let output = Command::new(env::var_os("RUSTC").unwrap())
        .arg("--version")
        .output()
        .expect("query rustc");
    assert!(output.status.success());
    println!(
        "cargo:rustc-env=BENCH_RUSTC={}",
        String::from_utf8_lossy(&output.stdout).trim()
    );
}
