//! Win32 pipe ownership and access control. These calls are synchronous.

use std::io;
use std::path::Path;
use std::ptr::null_mut;

use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
use windows_sys::Win32::Foundation::{HLOCAL, LocalFree};
use windows_sys::Win32::Security::Authorization::{
    ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW, GetSecurityInfo,
    SDDL_REVISION_1, SE_KERNEL_OBJECT,
};
use windows_sys::Win32::Security::{OWNER_SECURITY_INFORMATION, PSID, SECURITY_ATTRIBUTES};

struct LocalAllocation(HLOCAL);

impl Drop for LocalAllocation {
    #[allow(unsafe_code)]
    fn drop(&mut self) {
        // SAFETY: each instance owns an allocation that Windows requires us to free with LocalFree.
        unsafe { LocalFree(self.0) };
    }
}

/// The SID of the user in the current process token, in Windows string form.
#[allow(unsafe_code)]
pub(super) fn current_user_sid() -> std::io::Result<String> {
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use windows_sys::Win32::Foundation::ERROR_INSUFFICIENT_BUFFER;
    use windows_sys::Win32::Security::{GetTokenInformation, TOKEN_QUERY, TOKEN_USER, TokenUser};
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    let mut token = null_mut();
    // SAFETY: OpenProcessToken writes a new owned handle to `token` on success.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: ownership of the freshly opened token handle transfers to OwnedHandle.
    let token = unsafe { OwnedHandle::from_raw_handle(token) };
    let mut size = 0;
    // SAFETY: a null buffer and zero length ask Windows for the required size.
    unsafe { GetTokenInformation(token.as_raw_handle(), TokenUser, null_mut(), 0, &mut size) };
    let error = std::io::Error::last_os_error();
    if error.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
        return Err(error);
    }
    // TokenUser writes a TOKEN_USER followed by its SID. Keep the buffer pointer-aligned.
    let mut buffer = vec![0usize; (size as usize).div_ceil(size_of::<usize>())];
    let user = buffer.as_mut_ptr().cast::<TOKEN_USER>();
    // SAFETY: `user` points into a writable buffer of at least `size` bytes.
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            user.cast(),
            size,
            &mut size,
        )
    } == 0
    {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: Windows initialized the TOKEN_USER and its SID in the buffer above.
    unsafe { sid_string((*user).User.Sid) }
}

/// `sid` must point to a valid SID in a live allocation.
#[allow(unsafe_code)]
unsafe fn sid_string(sid: PSID) -> io::Result<String> {
    use windows_sys::Win32::Globalization::lstrlenW;

    let mut string = null_mut();
    // SAFETY: both callers pass a valid SID from Windows backed by a live allocation.
    if unsafe { ConvertSidToStringSidW(sid, &mut string) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let _allocation = LocalAllocation(string.cast());
    // SAFETY: conversion returned a NUL-terminated UTF-16 string allocated by Windows.
    let sid = unsafe {
        String::from_utf16(std::slice::from_raw_parts(
            string,
            lstrlenW(string) as usize,
        ))
    };
    sid.map_err(io::Error::other)
}

#[allow(unsafe_code)]
pub(super) fn create_pipe(path: &Path, sddl: &str, first: bool) -> io::Result<NamedPipeServer> {
    let sddl: Vec<_> = sddl.encode_utf16().chain([0]).collect();
    let mut descriptor = null_mut();
    // SAFETY: sddl is NUL-terminated and Windows allocates the result.
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            null_mut(),
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    let descriptor = LocalAllocation(descriptor);
    let mut attributes = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.0,
        bInheritHandle: 0,
    };
    let mut options = ServerOptions::new();
    options
        .first_pipe_instance(first)
        .reject_remote_clients(true);
    // SAFETY: attributes and the descriptor it refers to stay live throughout pipe creation.
    unsafe {
        options.create_with_security_attributes_raw(
            path.as_os_str(),
            (&mut attributes as *mut SECURITY_ATTRIBUTES).cast(),
        )
    }
}

/// Rejects a handle if another user bound the well-known address before the supervisor.
#[allow(unsafe_code)]
pub(super) fn check_owner(
    client: &tokio::net::windows::named_pipe::NamedPipeClient,
) -> io::Result<()> {
    use std::os::windows::io::AsRawHandle;

    let expected = current_user_sid()?;
    let mut owner = null_mut();
    let mut descriptor = null_mut();
    // SAFETY: the client handle is live and Windows fills the two requested output pointers.
    let status = unsafe {
        GetSecurityInfo(
            client.as_raw_handle(),
            SE_KERNEL_OBJECT,
            OWNER_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            null_mut(),
            null_mut(),
            &mut descriptor,
        )
    };
    if status != 0 {
        return Err(io::Error::from_raw_os_error(status as i32));
    }
    let _descriptor = LocalAllocation(descriptor);
    if owner.is_null() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "supervisor pipe has no Windows owner",
        ));
    }
    // SAFETY: the non-null owner SID returned by GetSecurityInfo is within the live descriptor.
    if unsafe { sid_string(owner) }? != expected {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "supervisor pipe is owned by another Windows user",
        ));
    }
    Ok(())
}

#[allow(unsafe_code)]
pub(super) fn is_listening(path: &Path) -> bool {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::ERROR_SEM_TIMEOUT;
    use windows_sys::Win32::System::Pipes::WaitNamedPipeW;

    let path: Vec<_> = path.as_os_str().encode_wide().chain([0]).collect();
    // SAFETY: path is NUL-terminated and valid until WaitNamedPipeW returns.
    let ready = unsafe { WaitNamedPipeW(path.as_ptr(), 1) } != 0;
    ready || io::Error::last_os_error().raw_os_error() == Some(ERROR_SEM_TIMEOUT as i32)
}
