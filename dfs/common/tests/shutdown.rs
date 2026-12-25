//! SIGTERM stops a server that is serving a slow request: the request still
//! completes, and the process exits 0 well before a SIGKILL would come.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn spawn(extra: &[&str]) -> (Child, u16) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_shutdown_probe"))
        .args(extra)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(child.stdout.as_mut().unwrap())
        .read_line(&mut line)
        .unwrap();
    (child, line.trim().parse().unwrap())
}

fn sigterm(child: &Child) {
    let status = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
}

fn wait(child: &mut Child, within: Duration) -> Option<std::process::ExitStatus> {
    let start = Instant::now();
    while start.elapsed() < within {
        if let Some(s) = child.try_wait().unwrap() {
            return Some(s);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    None
}

#[test]
fn sigterm_finishes_the_in_flight_request_and_exits_zero() {
    let (mut child, port) = spawn(&[]);
    let mut conn = TcpStream::connect(("127.0.0.1", port)).unwrap();
    conn.write_all(b"GET /slow HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
        .unwrap();
    std::thread::sleep(Duration::from_millis(300));
    let start = Instant::now();
    sigterm(&child);

    let mut body = String::new();
    conn.read_to_string(&mut body).unwrap();
    assert!(body.starts_with("HTTP/1.1 200"), "{body}");
    assert!(body.ends_with("done"), "{body}");

    let status = wait(&mut child, Duration::from_secs(4)).expect("exited");
    assert_eq!(status.code(), Some(0));
    assert!(start.elapsed() < Duration::from_secs(4));
    // No new connection is accepted any more.
    assert!(TcpStream::connect(("127.0.0.1", port)).is_err());
}

#[test]
fn without_the_handler_sigterm_kills_the_request() {
    // The control: the probe without the helper dies of the signal (no exit
    // code), and the in-flight request never completes. (As PID 1 it would
    // ignore the signal instead; either way there is no clean exit.)
    let (mut child, port) = spawn(&["--no-handler"]);
    let mut conn = TcpStream::connect(("127.0.0.1", port)).unwrap();
    conn.write_all(b"GET /slow HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
        .unwrap();
    std::thread::sleep(Duration::from_millis(300));
    sigterm(&child);
    let status = wait(&mut child, Duration::from_secs(4)).expect("exited");
    assert_ne!(status.code(), Some(0));
    let mut body = String::new();
    let _ = conn.read_to_string(&mut body);
    assert!(!body.ends_with("done"));
}

#[test]
fn a_process_ends_with_a_vital_task_that_panics() {
    let (mut child, _) = spawn(&["--panics"]);
    let status = wait(&mut child, Duration::from_secs(4));
    let _ = child.kill();
    assert_eq!(status.expect("exited").code(), Some(1));
}
