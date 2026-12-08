//! Windows-only primitives for the authenticated local Supervisor service.

use std::ffi::OsStr;
use std::io;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::RawHandle;
use std::path::Path;
use std::ptr::null_mut;
use tokio::net::windows::named_pipe::NamedPipeServer;
use windows_sys::Win32::Foundation::{CloseHandle, LocalFree, INVALID_HANDLE_VALUE};
use windows_sys::Win32::Security::Authorization::{
    ConvertStringSecurityDescriptorToSecurityDescriptorW, ConvertStringSidToSidW,
    GetNamedSecurityInfoW, SE_FILE_OBJECT,
};
use windows_sys::Win32::Security::{
    AclSizeInformation, EqualSid, GetAce, GetAclInformation, GetSecurityDescriptorControl,
    GetSecurityDescriptorDacl, ACCESS_ALLOWED_ACE, ACE_HEADER, ACL, ACL_SIZE_INFORMATION,
    SE_DACL_PROTECTED,
};
use windows_sys::Win32::Security::{
    GetTokenInformation, TokenUser, DACL_SECURITY_INFORMATION, OWNER_SECURITY_INFORMATION,
    PROTECTED_DACL_SECURITY_INFORMATION, SECURITY_ATTRIBUTES, TOKEN_QUERY, TOKEN_USER,
};
use windows_sys::Win32::Storage::FileSystem::{
    FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_FLAG_OVERLAPPED, PIPE_ACCESS_DUPLEX,
};
use windows_sys::Win32::System::Pipes::{
    CreateNamedPipeW, PIPE_READMODE_BYTE, PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE,
    PIPE_UNLIMITED_INSTANCES, PIPE_WAIT,
};
use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

const PRIVATE_DACL: &str = "D:P(A;;GA;;;OW)(A;;GA;;;SY)(A;;GA;;;BA)";

fn wide(value: &OsStr) -> Vec<u16> {
    value.encode_wide().chain(Some(0)).collect()
}

fn security_descriptor() -> io::Result<*mut core::ffi::c_void> {
    let descriptor = wide(OsStr::new(PRIVATE_DACL));
    let mut security_descriptor = null_mut();
    // SAFETY: descriptor is NUL terminated and the output pointer is valid.
    let ok = unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            descriptor.as_ptr(),
            1,
            &mut security_descriptor,
            null_mut(),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(security_descriptor)
}

/// Apply a protected DACL for the current owner, LocalSystem, and administrators.
pub(crate) fn secure_path(path: &Path) -> io::Result<()> {
    let path = wide(path.as_os_str());
    let descriptor = security_descriptor()?;
    // SAFETY: both pointers remain valid for this call; the descriptor is freed below.
    let ok = unsafe {
        windows_sys::Win32::Security::SetFileSecurityW(
            path.as_ptr(),
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            descriptor,
        )
    };
    // SAFETY: the descriptor was allocated by ConvertStringSecurityDescriptorToSecurityDescriptorW.
    unsafe { LocalFree(descriptor) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Reject role-token files whose DACL grants access outside the owner, System, and administrators.
pub(crate) fn verify_private_file(path: &Path) -> io::Result<()> {
    let path = wide(path.as_os_str());
    let mut dacl: *mut ACL = null_mut();
    let mut owner = null_mut();
    let mut descriptor = null_mut();
    // SAFETY: output pointers are valid and path is NUL terminated.
    let error = unsafe {
        GetNamedSecurityInfoW(
            path.as_ptr(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION | OWNER_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            &mut dacl,
            null_mut(),
            &mut descriptor,
        )
    };
    if error != 0 {
        return Err(io::Error::from_raw_os_error(error as i32));
    }
    let result = (|| {
        let mut token = null_mut();
        // SAFETY: GetCurrentProcess returns a pseudo-handle; token is a valid output pointer.
        if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut required = 0;
        // SAFETY: this sizing call intentionally supplies no buffer.
        unsafe { GetTokenInformation(token, TokenUser, null_mut(), 0, &mut required) };
        if required == 0 {
            unsafe { CloseHandle(token) };
            return Err(io::Error::last_os_error());
        }
        let mut token_buffer =
            vec![0usize; (required as usize).div_ceil(std::mem::size_of::<usize>())];
        // SAFETY: the aligned buffer is large enough for the token user record.
        let token_ok = unsafe {
            GetTokenInformation(
                token,
                TokenUser,
                token_buffer.as_mut_ptr().cast(),
                required,
                &mut required,
            )
        };
        unsafe { CloseHandle(token) };
        if token_ok == 0 || owner.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: GetTokenInformation populated TOKEN_USER in the aligned buffer.
        let current_user = unsafe { (*token_buffer.as_ptr().cast::<TOKEN_USER>()).User.Sid };
        // SAFETY: both SIDs are valid pointers owned by the descriptor and token buffer.
        if unsafe { EqualSid(owner, current_user) } == 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "role token file is not owned by the current user",
            ));
        }
        let mut present = 0;
        let mut defaulted = 0;
        // SAFETY: descriptor and output pointers are valid for the API call.
        if unsafe { GetSecurityDescriptorDacl(descriptor, &mut present, &mut dacl, &mut defaulted) }
            == 0
            || present == 0
            || dacl.is_null()
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "role token file has no private DACL",
            ));
        }
        let mut control = 0;
        let mut revision = 0;
        // SAFETY: descriptor and output pointers are valid for the API call.
        if unsafe { GetSecurityDescriptorControl(descriptor, &mut control, &mut revision) } == 0
            || control & SE_DACL_PROTECTED == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "role token file DACL is not protected from inheritance",
            ));
        }
        let allowed = [
            Sid::new("S-1-3-4")?,
            Sid::new("S-1-5-18")?,
            Sid::new("S-1-5-32-544")?,
        ];
        let mut info = ACL_SIZE_INFORMATION::default();
        // SAFETY: dacl points to a valid ACL returned by GetNamedSecurityInfoW.
        if unsafe {
            GetAclInformation(
                dacl,
                (&mut info as *mut ACL_SIZE_INFORMATION).cast(),
                std::mem::size_of::<ACL_SIZE_INFORMATION>() as u32,
                AclSizeInformation,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        for index in 0..info.AceCount {
            let mut ace = null_mut();
            // SAFETY: index is bounded by the ACL's reported ACE count.
            if unsafe { GetAce(dacl, index, &mut ace) } == 0 || ace.is_null() {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: every ACE begins with ACE_HEADER.
            let header = unsafe { &*(ace.cast::<ACE_HEADER>()) };
            if header.AceType != 0 {
                continue;
            }
            // SAFETY: AceType identifies this allocation as ACCESS_ALLOWED_ACE.
            let allowed_ace = unsafe { &*(ace.cast::<ACCESS_ALLOWED_ACE>()) };
            let trustee = (&allowed_ace.SidStart as *const u32).cast_mut().cast();
            if !allowed
                .iter()
                .any(|sid| unsafe { EqualSid(trustee, sid.0) } != 0)
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "role token file DACL grants access to another principal",
                ));
            }
        }
        Ok(())
    })();
    // SAFETY: descriptor was allocated by GetNamedSecurityInfoW.
    unsafe { LocalFree(descriptor) };
    result
}

struct Sid(*mut core::ffi::c_void);
impl Sid {
    fn new(value: &str) -> io::Result<Self> {
        let value = wide(OsStr::new(value));
        let mut result = null_mut();
        // SAFETY: value is NUL terminated and result is a valid output pointer.
        if unsafe { ConvertStringSidToSidW(value.as_ptr(), &mut result) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(result))
    }
}
impl Drop for Sid {
    fn drop(&mut self) {
        unsafe { LocalFree(self.0) };
    }
}

/// Create an overlapped named-pipe instance with a protected per-user DACL.
pub(crate) fn create_pipe_server(
    name: &OsStr,
    first_instance: bool,
) -> io::Result<NamedPipeServer> {
    let name = wide(name);
    let descriptor = security_descriptor()?;
    let mut attributes = SECURITY_ATTRIBUTES {
        nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor,
        bInheritHandle: 0,
    };
    // SAFETY: the name and security attributes remain valid for the call.
    let open_mode = PIPE_ACCESS_DUPLEX
        | FILE_FLAG_OVERLAPPED
        | if first_instance {
            FILE_FLAG_FIRST_PIPE_INSTANCE
        } else {
            0
        };
    let handle = unsafe {
        CreateNamedPipeW(
            name.as_ptr(),
            open_mode,
            PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
            PIPE_UNLIMITED_INSTANCES,
            64 * 1024,
            64 * 1024,
            0,
            &mut attributes,
        )
    };
    // SAFETY: descriptor was allocated by ConvertStringSecurityDescriptorToSecurityDescriptorW.
    unsafe { LocalFree(descriptor) };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: CreateNamedPipeW returned a new overlapped pipe handle; Tokio takes ownership.
    unsafe { NamedPipeServer::from_raw_handle(handle as RawHandle) }
}
