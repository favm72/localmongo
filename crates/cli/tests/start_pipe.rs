//! `localmongo start` must not leak its stdout/stderr pipes to the background server.
//! If it did, `localmongo start | something` and test harnesses that capture the output would
//! wait until the server exits.

use std::io::Read;
use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

fn localmongo(home: &std::path::Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_localmongo"));
    cmd.env("LOCALMONGO_HOME", home);
    cmd
}

#[test]
fn start_closes_its_output_pipes_when_it_returns() {
    let home = tempfile::tempdir().unwrap();
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    assert!(localmongo(home.path()).args(["create", "piped", "--port", &port.to_string()]).status().unwrap().success());

    let mut child =
        localmongo(home.path()).args(["start", "piped"]).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut out = String::new();
        let mut err = String::new();
        stdout.read_to_string(&mut out).unwrap(); // returns only when every writer has closed the pipe
        stderr.read_to_string(&mut err).unwrap();
        let _ = tx.send(out);
    });
    let output = rx.recv_timeout(Duration::from_secs(20));
    let started = child.wait().unwrap().success();

    // Always stop the server, even when the assertions below fail.
    let _ = localmongo(home.path()).args(["stop", "piped"]).status();

    assert!(started, "`localmongo start` failed");
    let output = output.expect("the output pipe stayed open: the background server inherited it");
    assert!(output.contains("started"), "unexpected output: {output}");
}
