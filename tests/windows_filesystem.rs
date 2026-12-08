#![cfg(windows)]

use agent_supervisor::{
    execute, EnforcementRequirement, EnvironmentPolicy, ExecutionRequest, FilesystemAccess,
    FilesystemGrant, FilesystemPolicy,
};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream, UdpSocket};
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

fn request(
    args: Vec<String>,
    policy: FilesystemPolicy,
    working_directory: Option<PathBuf>,
) -> ExecutionRequest {
    let windir = std::env::var_os("WINDIR").expect("WINDIR");
    request_for(
        PathBuf::from(windir).join("System32").join("cmd.exe"),
        args,
        policy,
        working_directory,
    )
}

fn request_for(
    executable: PathBuf,
    args: Vec<String>,
    filesystem: FilesystemPolicy,
    working_directory: Option<PathBuf>,
) -> ExecutionRequest {
    ExecutionRequest {
        executable,
        args,
        working_directory,
        policy: agent_supervisor::SandboxPolicy {
            environment: EnvironmentPolicy {
                inherit: [
                    "SystemRoot",
                    "WINDIR",
                    "ComSpec",
                    "PATH",
                    "PATHEXT",
                    "TEMP",
                    "TMP",
                    "USERPROFILE",
                    "HOMEDRIVE",
                    "HOMEPATH",
                    "APPDATA",
                    "LOCALAPPDATA",
                    "ProgramData",
                    "ALLUSERSPROFILE",
                ]
                .into_iter()
                .map(str::to_owned)
                .collect(),
                variables: BTreeMap::new(),
                executable_search_paths: Vec::new(),
            },
            filesystem: Some(filesystem),
            enforcement: EnforcementRequirement::Required,
            ..agent_supervisor::SandboxPolicy::default()
        },
    }
}

#[tokio::test]
async fn appcontainer_enforces_read_and_write_grants() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let denied_directory = tempfile::tempdir().expect("denied temporary directory");
    let allowed = directory.path().join("allowed.txt");
    let denied = denied_directory.path().join("denied.txt");
    std::fs::write(&allowed, "allowed\r\n").expect("allowed file");
    std::fs::write(&denied, "secret\r\n").expect("denied file");

    let read = execute(
        &request(
            vec!["/C".into(), "type".into(), allowed.display().to_string()],
            FilesystemPolicy::new(vec![FilesystemGrant {
                root: directory.path().to_path_buf(),
                access: vec![FilesystemAccess::Read],
            }]),
            Some(directory.path().to_path_buf()),
        ),
        b"",
    )
    .await
    .expect("read execution");
    assert!(read.success);
    assert!(String::from_utf8_lossy(&read.stdout).contains("allowed"));

    let created = directory.path().join("created.txt");
    let write = execute(
        &request(
            vec![
                "/C".into(),
                "echo created".into(),
                ">".into(),
                created.display().to_string(),
            ],
            FilesystemPolicy::new(vec![FilesystemGrant {
                root: directory.path().to_path_buf(),
                access: vec![FilesystemAccess::Read, FilesystemAccess::Write],
            }]),
            Some(directory.path().to_path_buf()),
        ),
        b"",
    )
    .await
    .expect("write execution");
    assert!(
        write.success,
        "stderr: {}",
        String::from_utf8_lossy(&write.stderr)
    );
    assert!(std::fs::read_to_string(created)
        .unwrap()
        .contains("created"));

    let denied_read = execute(
        &request(
            vec!["/C".into(), "type".into(), denied.display().to_string()],
            FilesystemPolicy::new(vec![FilesystemGrant {
                root: directory.path().to_path_buf(),
                access: vec![FilesystemAccess::Read],
            }]),
            Some(directory.path().to_path_buf()),
        ),
        b"",
    )
    .await
    .expect("denied execution");
    assert!(!denied_read.success);
}

#[tokio::test]
async fn filesystem_sandbox_preserves_host_network_loopback() {
    let windir = std::env::var_os("WINDIR").expect("WINDIR");
    let curl = PathBuf::from(windir).join("System32").join("curl.exe");
    let mut failures = Vec::new();
    // The Windows loopback exemption is installed through the OS networking
    // service. Hosted runners can briefly abort the first AppContainer TCP
    // connection while that exemption propagates, so retry with a fresh
    // listener and AppContainer. A persistent denial still fails the test.
    for attempt in 1..=3 {
        let directory = tempfile::tempdir().expect("temporary working directory");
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
                            .set_read_timeout(Some(Duration::from_secs(3)))
                            .expect("request read timeout");
                        let mut request = Vec::new();
                        let mut chunk = [0u8; 512];
                        while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                            let count = match stream.read(&mut chunk) {
                                Ok(0) => return false,
                                Ok(count) => count,
                                Err(_) => return false,
                            };
                            request.extend_from_slice(&chunk[..count]);
                        }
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

        let mut request = request_for(
            curl.clone(),
            vec![
                "--silent".into(),
                "--show-error".into(),
                "--noproxy".into(),
                "*".into(),
                "--connect-timeout".into(),
                "3".into(),
                format!("http://127.0.0.1:{port}"),
            ],
            FilesystemPolicy::new(vec![FilesystemGrant {
                root: directory.path().to_path_buf(),
                access: vec![FilesystemAccess::Read],
            }]),
            Some(directory.path().to_path_buf()),
        );
        request.policy.limits.timeout_ms = 10_000;
        let output = execute(&request, b"").await;
        let received = receiver.join().expect("network receiver");
        match output {
            Ok(output) if output.success && received && output.stdout == b"rooagi" => return,
            Ok(output) => failures.push(format!(
                "attempt {attempt}: success={}, received_request={received}, stdout={:?}, stderr={}",
                output.success,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            )),
            Err(error) => failures.push(format!(
                "attempt {attempt}: execution failed: {error} (received_request={received})"
            )),
        }
        thread::sleep(Duration::from_millis(100));
    }
    panic!(
        "filesystem-isolated AppContainer could not reach host loopback:\n{}",
        failures.join("\n")
    );
}

#[tokio::test]
async fn disabled_network_blocks_connections_to_host_interface() {
    let route_probe = UdpSocket::bind(("0.0.0.0", 0)).expect("bind route probe");
    route_probe
        .connect(("192.0.2.1", 80))
        .expect("select outbound interface");
    let interface_ip = route_probe.local_addr().expect("route address").ip();
    assert!(interface_ip.is_ipv4() && !interface_ip.is_loopback());

    let host_listener = TcpListener::bind((interface_ip, 0)).expect("bind host baseline");
    let baseline_addr = host_listener.local_addr().expect("host baseline address");
    TcpStream::connect_timeout(&baseline_addr, Duration::from_secs(2))
        .expect("host must be able to reach the interface listener");
    host_listener
        .accept()
        .expect("accept host baseline connection");

    let listener = TcpListener::bind((interface_ip, 0)).expect("bind interface listener");
    let port = listener.local_addr().expect("listener address").port();
    listener
        .set_nonblocking(true)
        .expect("nonblocking listener");

    let directory = tempfile::tempdir().expect("temporary working directory");
    let windir = std::env::var_os("WINDIR").expect("WINDIR");
    let curl = PathBuf::from(windir).join("System32").join("curl.exe");
    let mut request = request_for(
        curl,
        vec![
            "--silent".into(),
            "--show-error".into(),
            "--connect-timeout".into(),
            "2".into(),
            "--max-time".into(),
            "3".into(),
            format!("http://{interface_ip}:{port}"),
        ],
        FilesystemPolicy::new(vec![FilesystemGrant {
            root: directory.path().to_path_buf(),
            access: vec![FilesystemAccess::Read],
        }]),
        Some(directory.path().to_path_buf()),
    );
    request.policy.network = agent_supervisor::NetworkMode::Disabled;
    // AppContainer can leave connect() pending until curl's own deadline on
    // some hosted Windows runners. Give the child more time than curl so the
    // test checks network denial rather than the supervisor's default timeout.
    request.policy.limits.timeout_ms = 10_000;

    let output = execute(&request, b"")
        .await
        .expect("execute in network-disabled AppContainer");
    assert!(
        !output.success,
        "network-disabled child connected to the host interface"
    );
    assert!(
        matches!(
            &output.termination,
            agent_supervisor::TerminationReason::Exited {
                code: Some(7 | 28),
                ..
            } | agent_supervisor::TerminationReason::TimedOut
        ),
        "curl must fail to connect, got {:?}; stderr: {}",
        output.termination,
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        matches!(listener.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
        "network-disabled child reached the host-interface listener"
    );
}

/// Host networking at best effort. Without an administrator Windows refuses
/// the AppContainer loopback exemption, and the child runs at low integrity
/// (receipt `Degraded`); with one it runs in an exempted AppContainer
/// (`Enforced`). Either way its writes stay inside the grants, a file already
/// there can be replaced, and it reaches a server on the host's loopback, such
/// as a local database or dev server. Nothing of the sandbox is left on the
/// granted folder afterwards.
#[tokio::test]
async fn best_effort_host_network_confines_writes_and_reaches_host_loopback() {
    let windir = std::env::var_os("WINDIR").expect("WINDIR");
    let system32 = PathBuf::from(windir).join("System32");

    // Writes, through cmd.
    let granted = tempfile::tempdir().expect("granted directory");
    let other = tempfile::tempdir().expect("ungranted directory");
    let inside = granted.path().join("inside.txt");
    let existing = granted.path().join("existing.txt");
    std::fs::write(&existing, "before").expect("existing file");
    let outside = other.path().join("outside.txt");
    let script = format!(
        "echo inside>{} & echo replaced>{} & echo outside>{}",
        inside.display(),
        existing.display(),
        outside.display(),
    );
    let mut request = request(
        vec!["/d".into(), "/c".into(), script],
        FilesystemPolicy::new(vec![FilesystemGrant {
            root: granted.path().to_path_buf(),
            access: vec![FilesystemAccess::Read, FilesystemAccess::Write],
        }]),
        Some(granted.path().to_path_buf()),
    );
    request.policy.enforcement = EnforcementRequirement::BestEffort;
    request.policy.limits.timeout_ms = 20_000;
    let output = execute(&request, b"")
        .await
        .expect("best-effort host-network child");
    assert!(
        matches!(
            output.enforcement,
            agent_supervisor::Enforcement::Enforced | agent_supervisor::Enforcement::Degraded
        ),
        "enforcement: {:?}",
        output.enforcement
    );
    assert_eq!(
        std::fs::read_to_string(&inside)
            .expect("write inside the grant")
            .trim(),
        "inside"
    );
    assert_eq!(
        std::fs::read_to_string(&existing)
            .expect("replace a file in the grant")
            .trim(),
        "replaced"
    );
    assert!(!outside.exists(), "wrote outside the grant");
    let acl = std::process::Command::new(system32.join("icacls.exe"))
        .arg(granted.path())
        .output()
        .expect("icacls");
    assert!(
        !String::from_utf8_lossy(&acl.stdout).contains("Mandatory Label"),
        "the granted folder kept a label: {}",
        String::from_utf8_lossy(&acl.stdout)
    );

    // The host's loopback, with curl as the sandboxed program itself, as in
    // filesystem_sandbox_preserves_host_network_loopback. With an
    // administrator the child gets an exempted AppContainer, and a hosted
    // runner can abort its first loopback connection while the exemption
    // propagates: retry with a fresh listener and AppContainer.
    let mut failures = Vec::new();
    for attempt in 1..=3 {
        let directory = tempfile::tempdir().expect("temporary working directory");
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("loopback listener");
        let port = listener.local_addr().expect("listener address").port();
        listener
            .set_nonblocking(true)
            .expect("nonblocking listener");
        // Answers one request, or gives up after 10 seconds (curl stops at
        // 5) so a refused connection fails the attempt instead of hanging it.
        let server = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).expect("blocking stream");
                        stream
                            .set_read_timeout(Some(Duration::from_secs(3)))
                            .expect("request read timeout");
                        let mut request = [0u8; 1024];
                        let _ = stream.read(&mut request);
                        stream
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\nrooagi",
                            )
                            .expect("loopback response");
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
        let mut request = request_for(
            system32.join("curl.exe"),
            vec![
                "--silent".into(),
                "--show-error".into(),
                "--noproxy".into(),
                "*".into(),
                "--connect-timeout".into(),
                "5".into(),
                format!("http://127.0.0.1:{port}"),
            ],
            FilesystemPolicy::new(vec![FilesystemGrant {
                root: directory.path().to_path_buf(),
                access: vec![FilesystemAccess::Read, FilesystemAccess::Write],
            }]),
            Some(directory.path().to_path_buf()),
        );
        request.policy.enforcement = EnforcementRequirement::BestEffort;
        request.policy.limits.timeout_ms = 20_000;
        let output = execute(&request, b"").await;
        let reached = server.join().expect("loopback server");
        match output {
            Ok(output) if reached && output.stdout == b"rooagi" => return,
            Ok(output) => failures.push(format!(
                "attempt {attempt}: reached={reached}, enforcement={:?}, stdout={}, stderr={}",
                output.enforcement,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            )),
            Err(error) => failures.push(format!(
                "attempt {attempt}: reached={reached}, error={error:?}"
            )),
        }
    }
    panic!(
        "the child did not reach the host loopback server:\n{}",
        failures.join("\n")
    );
}
