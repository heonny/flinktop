//! README promises these, for scripts that start flinktop.

use std::process::{Command, Stdio};

fn exit_code(args: &[&str]) -> Option<i32> {
    Command::new(env!("CARGO_BIN_EXE_flinktop"))
        .args(args)
        .stdin(Stdio::null())
        .output()
        .unwrap()
        .status
        .code()
}

#[test]
fn says_whether_it_could_start() {
    assert_eq!(exit_code(&["--version"]), Some(0));
    assert_eq!(exit_code(&["--ca-cert", "does-not-exist.pem"]), Some(1));
    assert_eq!(exit_code(&["--no-such-option"]), Some(2));
    // Without the address they must not reach whichever cluster is the default.
    assert_eq!(exit_code(&["--allow-actions"]), Some(2));
}
