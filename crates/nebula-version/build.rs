use std::path::Path;

#[path = "src/build_info.rs"]
mod build_info;

fn main() {
    // Not a full path: it would stay the same if the project is moved.
    let root = Path::new("../..");
    for source in build_info::SOURCES {
        println!("cargo:rerun-if-changed={}", root.join(source).display());
    }
    // Each commit and each change of the branch adds to this file.
    if let Some(log) = build_info::git(root, &["rev-parse", "--git-path", "logs/HEAD"]) {
        println!("cargo:rerun-if-changed={}", root.join(log).display());
    }
    let version = build_info::describe(env!("CARGO_PKG_VERSION"), root);
    println!("cargo:rustc-env=NEBULA_VERSION={version}");
}
