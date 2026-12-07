//! `serve --exit-with-parent`: the server must stop when its stdin pipe is closed, so a crashed
//! test harness never leaves a server behind.

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn serve_with_piped_stdin(extra: &[&str]) -> Child {
    Command::new(env!("CARGO_BIN_EXE_localmongo"))
        .args(["serve", "--in-memory", "--port", "0", "--log-level", "warn"])
        .args(extra)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("cannot start localmongo")
}

fn read_ready_line(child: &mut Child) -> serde_json::Value {
    let stdout = child.stdout.take().expect("stdout is piped");
    let mut line = String::new();
    BufReader::new(stdout).read_line(&mut line).expect("ready line");
    serde_json::from_str(&line).expect("ready line is JSON")
}

fn wait_for_exit(child: &mut Child, within: Duration) -> Option<std::process::ExitStatus> {
    let started = Instant::now();
    while started.elapsed() < within {
        if let Some(status) = child.try_wait().unwrap() {
            return Some(status);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    None
}

#[test]
fn stays_up_while_stdin_is_open_and_exits_when_it_closes() {
    let mut child = serve_with_piped_stdin(&["--exit-with-parent"]);
    let ready = read_ready_line(&mut child);
    assert_eq!(ready["persistent"], false);

    assert!(
        wait_for_exit(&mut child, Duration::from_millis(600)).is_none(),
        "the server must keep running while its stdin is open"
    );

    drop(child.stdin.take()); // what the OS does when the parent process dies
    let status = wait_for_exit(&mut child, Duration::from_secs(10));
    if status.is_none() {
        let _ = child.kill();
    }
    assert!(status.expect("the server must exit after stdin is closed").success());
}

#[test]
fn without_the_flag_closing_stdin_does_not_stop_the_server() {
    let mut child = serve_with_piped_stdin(&[]);
    read_ready_line(&mut child);
    drop(child.stdin.take());
    let exited = wait_for_exit(&mut child, Duration::from_millis(800));
    let _ = child.kill();
    assert!(exited.is_none(), "only --exit-with-parent ties the server to its stdin");
}

#[test]
fn cannot_be_combined_with_a_named_instance() {
    let output = Command::new(env!("CARGO_BIN_EXE_localmongo"))
        .args(["serve", "--instance", "default", "--exit-with-parent"])
        .stdin(Stdio::null())
        .output()
        .expect("cannot run localmongo");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("cannot be used with"), "unexpected message: {stderr}");
}
