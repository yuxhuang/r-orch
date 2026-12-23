//! Cargo names the build profile to a build script alone. `debug_assertions` does not
//! name it, because a release profile can turn them on.
fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rustc-check-cfg=cfg(fixture_admission)");
    // The longer SQLite admission wait of test fixtures, never in a release build.
    if std::env::var_os("CARGO_FEATURE_TEST_SUPPORT").is_some()
        && std::env::var("PROFILE").is_ok_and(|profile| profile == "debug")
    {
        println!("cargo::rustc-cfg=fixture_admission");
    }
}
