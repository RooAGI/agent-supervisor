#![cfg(target_os = "linux")]

use agent_supervisor::{
    execute, EnforcementRequirement, ExecutionRequest, FilesystemAccess, FilesystemGrant,
    FilesystemPolicy, NetworkMode,
};
use std::fs;
use std::io::Write;
use std::net::TcpListener;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

fn request(script: &str, root: PathBuf) -> ExecutionRequest {
    let working_directory = root.clone();
    let mut grants = vec![FilesystemGrant {
        root,
        access: vec![FilesystemAccess::Read, FilesystemAccess::Write],
    }];
    for path in ["/bin", "/usr/bin", "/lib", "/lib64", "/usr/lib", "/etc"] {
        let path = PathBuf::from(path);
        if path.exists() {
            grants.push(FilesystemGrant {
                root: path,
                access: vec![FilesystemAccess::Read],
            });
        }
    }
    ExecutionRequest {
        executable: PathBuf::from("/bin/sh"),
        args: vec!["-c".into(), script.into()],
        working_directory: Some(working_directory),
        policy: agent_supervisor::SandboxPolicy {
            filesystem: Some(FilesystemPolicy::new(grants)),
            // Landlock remains active even when a hosted runner does not let
            // the process create a cgroup for process-tree enforcement.
            enforcement: EnforcementRequirement::BestEffort,
            ..agent_supervisor::SandboxPolicy::default()
        },
    }
}

#[tokio::test]
async fn landlock_allows_granted_tree_and_denies_ungranted_tree() {
    let base = std::env::temp_dir().join(format!("agent-supervisor-fs-{}", std::process::id()));
    let allowed = base.join("allowed");
    let denied = base.join("denied");
    fs::create_dir_all(&allowed).unwrap();
    fs::create_dir_all(&denied).unwrap();
    fs::write(allowed.join("value"), b"allowed").unwrap();
    fs::write(denied.join("value"), b"denied").unwrap();

    let allowed_output = execute(
        &request(&format!("cat {}/value", allowed.display()), allowed.clone()),
        b"",
    )
    .await
    .unwrap();
    assert!(allowed_output.success);
    assert_eq!(allowed_output.stdout, b"allowed");

    let denied_output = execute(
        &request(&format!("cat {}/value", denied.display()), allowed),
        b"",
    )
    .await
    .unwrap();
    assert!(!denied_output.success);

    fs::remove_dir_all(base).unwrap();
}

#[tokio::test]
async fn landlock_preserves_host_network_loopback() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("loopback listener");
    let port = listener.local_addr().expect("listener address").port();
    listener
        .set_nonblocking(true)
        .expect("nonblocking listener");
    let receiver = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\nrooagi",
                        )
                        .expect("network response");
                    return true;
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if Instant::now() >= deadline {
                        return false;
                    }
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => return false,
            }
        }
    });

    let output = execute(
        &request(
            &format!(
                "/usr/bin/curl --silent --show-error --connect-timeout 3 http://127.0.0.1:{port}"
            ),
            std::env::current_dir().expect("working directory"),
        ),
        b"",
    )
    .await
    .expect("network execution");
    let received = receiver.join().expect("network receiver");
    assert!(
        output.success,
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(received);
    assert_eq!(output.stdout, b"rooagi");
}

/// Whether this host lets a child into a loopback-only namespace. Hosts that
/// forbid unprivileged user namespaces (Ubuntu 24.04's AppArmor default,
/// container seccomp profiles) refuse the mode up front; the tests then check
/// that refusal instead.
async fn loopback_available() -> bool {
    match execute(&loopback_request("true"), b"").await {
        Ok(_) => true,
        Err(error) => {
            let message = error.to_string();
            assert_eq!(error.code(), "unsupported");
            assert!(
                message.contains("loopback-only networking is not available on this host"),
                "a refusal names the mode: {message}"
            );
            eprintln!("skipping: {message}");
            false
        }
    }
}

fn loopback_request(script: &str) -> ExecutionRequest {
    let mut request = request(script, fs::canonicalize(std::env::temp_dir()).unwrap());
    request.policy.network = NetworkMode::Loopback;
    request
}

#[tokio::test]
async fn loopback_mode_serves_and_reaches_its_own_localhost() {
    if !loopback_available().await {
        return;
    }
    // Both the specific and the wildcard bind work for the child itself.
    for address in ["127.0.0.1", "0.0.0.0"] {
        let script = format!(
            r#"/usr/bin/perl -MIO::Socket::INET -e '
my $server = IO::Socket::INET->new(LocalAddr => "{address}", LocalPort => 0, Listen => 1, ReuseAddr => 1) or die "listen: $!";
my $port = $server->sockport;
if (fork() == 0) {{ my $conn = $server->accept; print $conn "rooagi"; close $conn; exit 0 }}
my $client = IO::Socket::INET->new(PeerAddr => "127.0.0.1", PeerPort => $port, Timeout => 3) or die "connect: $!";
my $reply = <$client>; print $reply; wait;
'"#
        );
        let output = execute(&loopback_request(&script), b"")
            .await
            .expect("loopback");
        assert!(
            output.success,
            "{address}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.stdout, b"rooagi", "{address}");
    }
}

#[tokio::test]
async fn loopback_mode_wildcard_server_is_unreachable_from_the_host() {
    if !loopback_available().await {
        return;
    }
    // The child listens on every interface of its namespace; the host's own
    // loopback and addresses are a different network, so nothing reaches it.
    let output_port =
        std::env::temp_dir().join(format!("agent-supervisor-port-{}", std::process::id()));
    let _ = fs::remove_file(&output_port);
    let script = format!(
        r#"/usr/bin/perl -MIO::Socket::INET -e '
my $server = IO::Socket::INET->new(LocalAddr => "0.0.0.0", LocalPort => 0, Listen => 5, ReuseAddr => 1) or die "listen: $!";
open my $out, ">", "{}" or die; print $out $server->sockport; close $out;
$SIG{{ALRM}} = sub {{ print "no connection"; exit 0 }}; alarm 3;
my $conn = $server->accept; print "accepted";
'"#,
        output_port.display()
    );
    let child = tokio::spawn(async move { execute(&loopback_request(&script), b"").await });
    let deadline = Instant::now() + Duration::from_secs(3);
    let port = loop {
        if let Ok(text) = fs::read_to_string(&output_port) {
            if let Ok(port) = text.trim().parse::<u16>() {
                break port;
            }
        }
        assert!(Instant::now() < deadline, "the child never listened");
        thread::sleep(Duration::from_millis(20));
    };
    let reached = std::net::TcpStream::connect_timeout(
        &std::net::SocketAddr::from(([127, 0, 0, 1], port)),
        Duration::from_millis(500),
    )
    .is_ok();
    let output = child.await.unwrap().expect("loopback");
    let _ = fs::remove_file(&output_port);
    assert!(!reached, "the host reached the sandboxed server");
    assert_eq!(String::from_utf8_lossy(&output.stdout), "no connection");
}

#[tokio::test]
async fn loopback_mode_has_no_route_to_other_hosts() {
    if !loopback_available().await {
        return;
    }
    let script = r#"/usr/bin/perl -MIO::Socket::INET -e '
my $client = IO::Socket::INET->new(PeerAddr => "192.0.2.1", PeerPort => 80, Timeout => 3);
print $client ? "connected" : "refused: $!";
'"#;
    let output = execute(&loopback_request(script), b"")
        .await
        .expect("loopback");
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(
        text.starts_with("refused: Network is unreachable"),
        "{text} {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn loopback_mode_keeps_the_callers_file_ownership() {
    if !loopback_available().await {
        return;
    }
    let script = "/usr/bin/id -u";
    let output = execute(&loopback_request(script), b"")
        .await
        .expect("loopback");
    let uid = unsafe { libc_getuid() };
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).trim(),
        uid.to_string()
    );
}

extern "C" {
    #[link_name = "getuid"]
    fn libc_getuid() -> u32;
}
