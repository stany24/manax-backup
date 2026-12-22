//! `THIRD-PARTY-LICENSES` follows `Cargo.lock`: `licenses.sh` writes it again after a dependency change.

use std::collections::HashSet;

fn read(file: &str) -> String {
    std::fs::read_to_string(format!("{}/{file}", env!("CARGO_MANIFEST_DIR"))).unwrap()
}

/// The `name version` of each package of the lock file.
fn locked() -> HashSet<String> {
    let mut packages = HashSet::new();
    let mut name = None;
    for line in read("Cargo.lock").lines() {
        if let Some(value) = line.strip_prefix("name = ") {
            name = Some(value.trim_matches('"').to_owned());
        } else if let (Some(value), Some(name)) = (line.strip_prefix("version = "), name.take()) {
            packages.insert(format!("{name} {}", value.trim_matches('"')));
        }
    }
    packages
}

#[test]
fn the_licenses_follow_the_lock_file() {
    let locked = locked();
    let listed = read("THIRD-PARTY-LICENSES");
    let crates: Vec<&str> = listed
        .lines()
        .filter_map(|line| line.strip_prefix("Used by: "))
        .flat_map(|line| line.split(", "))
        .collect();
    assert!(crates.len() > 100);
    let stale: Vec<&&str> = crates.iter().filter(|krate| !locked.contains(**krate)).collect();
    assert!(stale.is_empty(), "run licenses.sh: {stale:?} are no longer locked");
}
