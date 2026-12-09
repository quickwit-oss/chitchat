use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::{env, io};

// Adapted from
// https://github.com/rust-lang/cargo/blob/485670b3983b52289a2f353d589c57fae2f60f82/tests/testsuite/support/mod.rs#L507
fn target_dir() -> PathBuf {
    env::current_exe()
        .ok()
        .map(|mut path| {
            path.pop();
            if path.ends_with("deps") {
                path.pop();
            }
            path
        })
        .unwrap()
}

/// Look up the path to a cargo-built binary within an integration test.
pub fn cargo_bin<S: AsRef<str>>(name: S) -> PathBuf {
    cargo_bin_str(name.as_ref())
}

fn cargo_bin_str(name: &str) -> PathBuf {
    let env_var = format!("CARGO_BIN_EXE_{name}");
    std::env::var_os(env_var)
        .map(|p| p.into())
        .unwrap_or_else(|| target_dir().join(format!("{}{}", name, env::consts::EXE_SUFFIX)))
}

/// Creates a `chitchat-test` command with provided list of arguments.
pub fn spawn_command(arguments: &str) -> io::Result<Child> {
    std::process::Command::new(cargo_bin("chitchat-test"))
        .args(arguments.split_whitespace())
        .stdout(Stdio::piped())
        .spawn()
}

/// A `chitchat-test` process listening on a port the OS picked, killed when dropped.
pub struct TestNode {
    child: Child,
    /// The address the node listens on, for gossip and for its API.
    pub listen_addr: SocketAddr,
}

impl TestNode {
    /// The base URL of the node's API.
    pub fn api_url(&self) -> String {
        format!("http://{}", self.listen_addr)
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
    }
}

/// Starts a `chitchat-test` node on a port the OS picks, and waits until it is listening.
///
/// The node writes `READY <listen address>` to stdout once its gossip and API
/// sockets are bound. `arguments` must not set `--listen_addr`.
pub fn spawn_node(arguments: &str) -> io::Result<TestNode> {
    let mut child = spawn_command(&format!("{arguments} --listen_addr 127.0.0.1:0"))?;
    let stdout = child.stdout.take().expect("stdout is piped");
    let mut lines = BufReader::new(stdout).lines();
    let listen_addr = loop {
        let line = match lines.next() {
            Some(Ok(line)) => line,
            // Reading fails with "Broken pipe" when the process has exited.
            result => {
                return Err(io::Error::other(format!(
                    "chitchat-test exited before reporting its address ({result:?})"
                )));
            }
        };
        match line.strip_prefix("READY ") {
            Some(addr) => break addr.parse().expect("valid socket address"),
            None => continue,
        }
    };
    Ok(TestNode { child, listen_addr })
}
