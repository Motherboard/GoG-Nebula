use std::process::Command;

#[test]
fn test_version_names_the_build() {
    let output = Command::new(env!("CARGO_BIN_EXE_gog-nebula-gui"))
        .arg("--version")
        .output()
        .unwrap();
    let said = String::from_utf8(output.stdout).unwrap();
    assert_eq!(
        said,
        format!("gog-nebula-gui {}\n", nebula_version::VERSION)
    );
}
