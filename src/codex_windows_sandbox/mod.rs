//! The write-restricted token and folder grants of OpenAI Codex's Windows
//! sandbox (`codex-rs/windows-sandbox-rs` in <https://github.com/openai/codex>,
//! Apache-2.0), copied with the few parts the Supervisor will use. Each file
//! names the commit it was copied from; compare against it to take later fixes.
//!
//! Not used yet. With the caller's own token, a write-restricted child cannot
//! create named pipes, so its piped subprocesses fail: only the token user's
//! SID among the restricting SIDs allows it, and for the real user that undoes
//! the write confinement. It is kept for a dedicated sandbox account (Codex's
//! elevated design), whose SID may be restricted to without that cost; until
//! then the best-effort fallback is a low-integrity token.
//!
//! The code is kept as Codex wrote it, run through this crate's rustfmt, so its
//! style differs from the rest of
//! the crate.
#![allow(clippy::all, unsafe_op_in_unsafe_fn, dead_code)]

pub(crate) mod acl;
pub(crate) mod token;
mod winutil;
