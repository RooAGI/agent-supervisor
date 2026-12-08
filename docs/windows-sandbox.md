# Windows sandbox

On Windows a child with a `FilesystemPolicy` runs in one of two native
sandboxes. An AppContainer is the default. A low-integrity token is the
fallback for best-effort host networking when Windows refuses the loopback
exemption. This page explains which one a child gets, what each confines, and
what the receipt's `enforcement` value means.

[Filesystem and network](network-host-mode.md) describes the network modes on
every platform, including the Windows loopback exemption.

## AppContainer

A filesystem-isolated child runs in an AppContainer:

- The Supervisor creates a per-launch AppContainer profile and deletes it when
  the child is released.
- It grants the container's SID access on each `FilesystemPolicy` root, as the
  grant's `FilesystemAccess` entries allow. The original DACLs are restored on
  release.
- It launches the child with `CreateProcessW` and `SECURITY_CAPABILITIES`.
  `NetworkMode::Disabled` adds no capabilities. Other modes add the
  `internetClient`, `internetClientServer` and `privateNetworkClientServer`
  capabilities.

Reads and writes are confined to the grants, and the receipt reports
`Enforcement::Enforced`.

### Environment

`CreateProcessW` starts an AppContainer only when the child's environment has
`LOCALAPPDATA`, under which Windows puts the container's own folders. Without
it the start fails with error 203 (`ERROR_ENVVAR_NOT_FOUND`). When the policy
neither sets nor inherits `LOCALAPPDATA`, the Supervisor adds its own value.

Child environments are cleared unless variables are inherited or set. A
Windows child started that way also needs `SystemRoot`. Without it, Node fails
with `listen UNKNOWN` or aborts while initialising its random number
generator. The Supervisor does not add `SystemRoot`, so callers should inherit
it. RooAGI Desktop does.

### Console window

The Supervisor service has no console. Without one, Windows gives each
console child, such as `powershell.exe` or `cmd.exe`, a new visible console
window. The Supervisor starts every child with `CREATE_NO_WINDOW`, in both
sandboxes and for unsandboxed children, so no window appears. Output still
reaches the caller through the pipes the Supervisor gives the child.

## Host loopback

Windows isolates AppContainers from the host's `127.0.0.1`. For
`NetworkMode::Host` the Supervisor asks for a loopback exemption for the
child's container with `NetworkIsolationSetAppContainerConfig`. Only an
administrator may set one.

When Windows refuses the exemption:

- With `EnforcementRequirement::Required`, the child does not start.
- With `EnforcementRequirement::BestEffort`, the child runs with a
  low-integrity token instead, and the receipt reports
  `Enforcement::Degraded`.

After the first refusal, later best-effort host-network launches in the same
process go straight to the fallback. The refusal is remembered for the life of
the process.

## Low-integrity fallback

The child's token is a copy of the caller's, created by
`CreateRestrictedToken` with `DISABLE_MAX_PRIVILEGE` and set to the low
mandatory level (`S-1-16-4096`).

Windows denies a low-integrity process every write to an object at a higher
level, and every file is at the medium level unless labelled otherwise. For the
child, each root the policy grants `FilesystemAccess::Write` or
`FilesystemAccess::Append` gets an inheritable low mandatory label. On
release, the root and everything in it are reset to the label the root had
before.

What it confines:

- Writes outside the granted roots are denied.
- Reads are not confined. The child reads what the caller can.
- Networking is the caller's, the host's loopback included. The Windows
  firewall isolates only AppContainers.
- What the child creates is low too, so its pipes and its own subprocesses
  work. Subprocesses inherit the token, and with it the same limits.

Limits:

- Two children granted the same root share its label. The first to be
  released resets it.
- A parent that terminates abruptly leaves a granted root labelled low, which
  lets other low-integrity processes write there.
- The reset clears a label that a file under the root had of its own.

### Why not a write-restricted token

OpenAI Codex confines writes with a write-restricted token instead
([Building the Codex Windows sandbox](https://openai.com/index/building-codex-windows-sandbox/)).
That token checks every write a second time against a short list of SIDs,
which only the writable roots grant. Its cleanup is exact, and an abrupt exit
leaves only an entry for a SID no process has.

Made from the caller's own token, though, it cannot create named pipes. Node,
and most tools that start subprocesses with piped output, fail with `EPERM`
or `EACCES`. Of the SIDs tested in the restricting list, only the token
user's own SID allowed it, and for the caller's account that undoes the write
confinement.

The token and ACL code of Codex's sandbox are copied, unused for now, into
`src/codex_windows_sandbox/` (`codex-rs/windows-sandbox-rs` in
[openai/codex](https://github.com/openai/codex), Apache-2.0, commit
`42252e2da9d7184eac130c6e60f4f46a06be343e`). They are kept for an optional
administrator setup that runs children as a dedicated sandbox account, as
Codex's elevated mode does. That account's own SID can be in the restricting
list without that cost.

## Comparison

| | AppContainer | Low-integrity fallback |
| --- | --- | --- |
| Reads | Granted roots only | Not confined |
| Writes | Granted roots only | Granted roots only |
| Network | By capability; none for `NetworkMode::Disabled` | The caller's |
| Host loopback | Only with an exemption | Yes |
| Piped subprocesses | Yes | Yes |
| Administrator needed | For the host loopback exemption | No |
| Changes to granted roots | An ACE for the container, restored on release | A low label, reset on release |
| Receipt | `Enforcement::Enforced` | `Enforcement::Degraded` |

The fallback is used only for `NetworkMode::Host` with
`EnforcementRequirement::BestEffort`. Callers that need read confinement must
request `EnforcementRequirement::Required` and handle the rejection.

## Known limitation: parent folders

An AppContainer can read an object only where its DACL names the container's
SID or `ALL APPLICATION PACKAGES`. On a typical Windows 11 machine, `C:\`,
`C:\Users` and the user profile grant neither.

Node's module loader resolves a script's real path with `fs.realpathSync`,
which calls `lstat` on every parent folder from the drive root down. Node in an
AppContainer therefore fails with
`EPERM: operation not permitted, lstat 'C:\'`, even when the script it loads is
granted. Other tools that inspect parent folders fail the same way. Changing
the DACL on `C:\` needs an administrator.

Codex hit the same failure
([openai/codex#34872](https://github.com/openai/codex/issues/34872)). OpenAI
explains why Codex does not use AppContainer in
[Building the Codex Windows sandbox](https://openai.com/index/building-codex-windows-sandbox/).

This limits network-off children. `NetworkMode::Disabled` children still run
in an AppContainer, so Node and similar tools fail there. The policy for this
case is not decided yet.

## Testing

Run the Windows suite on a Windows host:

```bash
cargo test --test windows_filesystem
```

- `appcontainer_enforces_read_and_write_grants` and
  `filesystem_sandbox_preserves_host_network_loopback` need an administrator,
  because they require the loopback exemption.
- `best_effort_host_network_confines_writes_and_reaches_host_loopback` runs as
  a normal user. Without an administrator it exercises the fallback and accepts
  `Enforcement::Degraded`. With one it gets an exempted AppContainer and
  `Enforcement::Enforced`. It also checks that a file in the grant can be
  replaced and that no label is left on the granted folder.
- `disabled_network_blocks_connections_to_host_interface` checks that a
  network-disabled AppContainer cannot reach a listener on the host's
  non-loopback interface.
