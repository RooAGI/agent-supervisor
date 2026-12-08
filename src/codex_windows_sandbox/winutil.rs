// Copied from OpenAI Codex, codex-rs/windows-sandbox-rs/src/winutil.rs, at commit
// 42252e2da9d7184eac130c6e60f4f46a06be343e
// (https://github.com/openai/codex). Copyright 2025 OpenAI, licensed under the
// Apache License, Version 2.0. Only `to_wide` is kept.

use std::ffi::OsStr;
use std::os::windows::ffi::OsStrExt;

pub fn to_wide<S: AsRef<OsStr>>(s: S) -> Vec<u16> {
    let mut v: Vec<u16> = s.as_ref().encode_wide().collect();
    v.push(0);
    v
}
