# Host network mode

`NetworkMode::Host` is the compatibility networking mode for a child process.
It does not create a network namespace, proxy, or destination allow-list. The
child uses the host's normal resolver, interfaces, routes, firewall rules, and
proxy environment. The operating system may still apply its own firewall or
security policy.

## Platform behavior

- Linux: filesystem rules are installed without changing networking, so the
  child inherits the host network stack.
- macOS: the Seatbelt filesystem profile explicitly allows inbound and
  outbound networking. Filesystem-isolated children must have their working
  directory and required system configuration paths granted.
- Windows: a filesystem-isolated child runs in an AppContainer. The launcher
  grants the internet and private-network capabilities, then installs a
  scoped loopback exemption for the child AppContainer. The exemption list is
  updated under a named system mutex and restored when the child is released.

Only an administrator may update the loopback exemption list. When Windows
refuses and the request's enforcement is `Required`, the child is not
started: a request for host networking never silently loses the host's
loopback. When enforcement is `BestEffort`, the child instead runs with a
low-integrity copy of the caller's token, and the receipt reports
`Degraded`:

- Writes are confined. Windows denies a low-integrity process every write to
  an object at a higher level, which every file is unless labelled otherwise.
  For the child, each root the policy grants write or append is given an
  inherited low label, which is reset on the root and its contents when the
  child is released.
- Reads are not confined: the child reads what the caller can.
- Networking is the caller's, the host's loopback included, because Windows
  isolates only AppContainers from loopback.
- What the child creates is low too, so its pipes and its own subprocesses
  work.

After the first refusal the launcher goes straight to this mode for later
best-effort host-network children. Two children granted the same root share
its label: the first to be released resets it. A parent that terminates
abruptly leaves a granted root labelled low, which lets low-integrity
processes write there. A stale exemption left by an
abrupt parent termination is harmless after the associated AppContainer
profile is deleted; later launches preserve all unrelated exemptions.

`NetworkMode::Disabled` denies IP networking and preserves only local Unix IPC
where supported. On Windows it requires a filesystem policy because the native
AppContainer boundary supplies both filesystem and network isolation. Callers
can inspect `platform_capabilities().network_isolation` before requiring it.

`NetworkMode::Loopback` lets the child listen locally and connect only to
`127.0.0.1` and `::1`, so it can run a local development server and reach it,
while connections to every other host are denied. Local Unix IPC is kept.

- Linux runs the child in a network namespace of its own, inside a user
  namespace that maps the caller's uid and gid, with only its loopback
  interface up. No other host exists for the child, so even a server bound to
  `0.0.0.0` is reachable from that namespace alone, and its loopback is not
  the host's: it cannot reach servers on the host's `127.0.0.1` either. It
  needs user namespaces; a host that forbids them (some container runtimes,
  `kernel.apparmor_restrict_unprivileged_userns`) refuses the command with a
  "loopback-only networking" error instead of running it with more network.
- macOS uses Seatbelt `localhost` address rules, which have one limit:
  Seatbelt cannot tell a wildcard bind (`0.0.0.0`, `::`) from a loopback one,
  so a server the child starts on every interface accepts connections from
  other hosts on the network. Outbound connections stay limited to loopback.
- Windows does not support the mode yet and refuses the request instead of
  widening it to `Host` or narrowing it to `Disabled`.

Check `platform_capabilities().loopback_network` first.

## Verification

The integration suite verifies host loopback through filesystem containment on
macOS and includes equivalent Linux and Windows tests. The Windows test must
run on a Windows host; cross-compilation only verifies the native API bindings
and control flow.
