//! Windows job object management and process liveness checks (plan §4.5; brief #006 decisions 4 and 10).
//!
//! This is the only module in the repository permitted to contain `unsafe` code.
//! Each `unsafe` block includes an explicit `// SAFETY:` rationale comment.

#[derive(Debug, thiserror::Error)]
pub enum JobError {
    #[error("CreateJobObjectW failed with error code {0}")]
    CreateJob(u32),
    #[error("SetInformationJobObject failed with error code {0}")]
    SetInformation(u32),
    #[error("AssignProcessToJobObject failed with error code {0}")]
    AssignProcess(u32),
}

/// Guard holding the open job object handle.
///
/// Dropping this guard closes the handle. When the last handle to a job object with
/// `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` is closed, all processes in the job are terminated.
pub struct JobGuard {
    #[cfg(windows)]
    handle: windows_sys::Win32::Foundation::HANDLE,
}

// SAFETY: Windows HANDLE to a job object is safe to transfer across threads.
unsafe impl Send for JobGuard {}
// SAFETY: Windows HANDLE to a job object is safe to share across threads.
unsafe impl Sync for JobGuard {}

static PROCESS_JOB_GUARD: std::sync::OnceLock<Option<JobGuard>> = std::sync::OnceLock::new();

/// Assign the current process to a Windows kill-on-close job object once per process lifetime.
///
/// The resulting [`JobGuard`] is kept in a process-lifetime static (`OnceLock`) so that
/// handle closing happens only when the OS tears the process down, never prematurely during
/// shutdown or inside in-process test runs (Decision 4).
pub fn ensure_process_job_object() {
    PROCESS_JOB_GUARD.get_or_init(|| match assign_self_to_kill_on_close_job() {
        Ok(g) => Some(g),
        Err(e) => {
            tracing::warn!("failed to assign process to kill-on-close job: {e}");
            None
        }
    });
}

impl Drop for JobGuard {
    fn drop(&mut self) {
        #[cfg(windows)]
        {
            if !self.handle.is_null() {
                // SAFETY: CloseHandle is called on the valid non-null job handle owned by JobGuard.
                unsafe {
                    windows_sys::Win32::Foundation::CloseHandle(self.handle);
                }
            }
        }
    }
}

/// Assign the current process to a Windows job object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`.
///
/// On Windows, this ensures that when the gateway process exits or crashes, all child and
/// descendant processes assigned to or inherited from this job object are terminated by the OS.
/// On non-Windows platforms, this is a no-op returning `Ok(JobGuard)`.
#[cfg(windows)]
pub fn assign_self_to_kill_on_close_job() -> Result<JobGuard, JobError> {
    use std::mem::size_of;
    use std::ptr;
    use windows_sys::Win32::Foundation::{CloseHandle, GetLastError};
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation, SetInformationJobObject,
    };
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    // SAFETY: CreateJobObjectW is called with null security attributes and name.
    let job = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
    if job.is_null() {
        // SAFETY: GetLastError is called immediately after a failed Win32 call.
        let err = unsafe { GetLastError() };
        return Err(JobError::CreateJob(err));
    }

    // SAFETY: Zero-initializing JOBOBJECT_EXTENDED_LIMIT_INFORMATION struct.
    let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
    info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;

    // SAFETY: SetInformationJobObject is called on the newly created job handle with a valid
    // pointer to JOBOBJECT_EXTENDED_LIMIT_INFORMATION of the exact size.
    let set_res = unsafe {
        SetInformationJobObject(
            job,
            JobObjectExtendedLimitInformation,
            &info as *const _ as *const _,
            size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        )
    };
    if set_res == 0 {
        // SAFETY: GetLastError and CloseHandle are called on failure to clean up the job handle.
        let err = unsafe { GetLastError() };
        unsafe { CloseHandle(job) };
        return Err(JobError::SetInformation(err));
    }

    // SAFETY: GetCurrentProcess returns a valid pseudo-handle to the current process,
    // and AssignProcessToJobObject is called with the valid job handle.
    let assign_res = unsafe { AssignProcessToJobObject(job, GetCurrentProcess()) };
    if assign_res == 0 {
        // SAFETY: GetLastError and CloseHandle are called on failure to clean up the job handle.
        let err = unsafe { GetLastError() };
        unsafe { CloseHandle(job) };
        return Err(JobError::AssignProcess(err));
    }

    Ok(JobGuard { handle: job })
}

#[cfg(not(windows))]
pub fn assign_self_to_kill_on_close_job() -> Result<JobGuard, JobError> {
    Ok(JobGuard {})
}

impl JobGuard {
    /// Create a job object of its own with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`, for one agent
    /// process and the tree it starts. Dropping the guard closes the handle, which ends every
    /// process still in the job. On non-Windows platforms this is a no-op.
    #[cfg(windows)]
    pub fn new_kill_on_close() -> Result<JobGuard, JobError> {
        use std::mem::size_of;
        use std::ptr;
        use windows_sys::Win32::Foundation::{CloseHandle, GetLastError};
        use windows_sys::Win32::System::JobObjects::{
            CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
            JobObjectExtendedLimitInformation, SetInformationJobObject,
        };

        // SAFETY: CreateJobObjectW is called with null security attributes and name.
        let job = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
        if job.is_null() {
            // SAFETY: GetLastError is called immediately after a failed Win32 call.
            let err = unsafe { GetLastError() };
            return Err(JobError::CreateJob(err));
        }
        // SAFETY: Zero-initializing JOBOBJECT_EXTENDED_LIMIT_INFORMATION struct.
        let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        // SAFETY: SetInformationJobObject is called on the newly created job handle with a valid
        // pointer to JOBOBJECT_EXTENDED_LIMIT_INFORMATION of the exact size.
        let set_res = unsafe {
            SetInformationJobObject(
                job,
                JobObjectExtendedLimitInformation,
                &info as *const _ as *const _,
                size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        };
        if set_res == 0 {
            // SAFETY: GetLastError and CloseHandle are called on failure to clean up the job handle.
            let err = unsafe { GetLastError() };
            unsafe { CloseHandle(job) };
            return Err(JobError::SetInformation(err));
        }
        Ok(JobGuard { handle: job })
    }

    #[cfg(not(windows))]
    pub fn new_kill_on_close() -> Result<JobGuard, JobError> {
        Ok(JobGuard {})
    }

    /// Put the process with the given OS id into this job. The process may already be in the
    /// gateway's own job: nested jobs (Windows 8 and later) allow it.
    #[cfg(windows)]
    pub fn assign_pid(&self, pid: u32) -> Result<(), JobError> {
        use windows_sys::Win32::Foundation::{CloseHandle, GetLastError};
        use windows_sys::Win32::System::JobObjects::AssignProcessToJobObject;
        use windows_sys::Win32::System::Threading::{OpenProcess, PROCESS_SET_QUOTA, PROCESS_TERMINATE};

        // SAFETY: OpenProcess is called with the two access rights AssignProcessToJobObject needs.
        let process = unsafe { OpenProcess(PROCESS_SET_QUOTA | PROCESS_TERMINATE, 0, pid) };
        if process.is_null() {
            // SAFETY: GetLastError is called immediately after a failed Win32 call.
            return Err(JobError::AssignProcess(unsafe { GetLastError() }));
        }
        // SAFETY: both handles are valid: the job is owned by this guard, the process was just opened.
        let res = unsafe { AssignProcessToJobObject(self.handle, process) };
        // SAFETY: GetLastError right after the call; CloseHandle on the process handle opened above.
        let err = unsafe { GetLastError() };
        unsafe { CloseHandle(process) };
        if res == 0 {
            return Err(JobError::AssignProcess(err));
        }
        Ok(())
    }

    #[cfg(not(windows))]
    pub fn assign_pid(&self, pid: u32) -> Result<(), JobError> {
        let _ = pid;
        Ok(())
    }

    /// End every process in the job at once (the whole tree of an agent).
    #[cfg(windows)]
    pub fn terminate(&self) {
        use windows_sys::Win32::System::JobObjects::TerminateJobObject;
        if !self.handle.is_null() {
            // SAFETY: TerminateJobObject is called on the valid job handle owned by this guard.
            unsafe {
                TerminateJobObject(self.handle, 1);
            }
        }
    }

    #[cfg(not(windows))]
    pub fn terminate(&self) {}
}

/// Check whether a process with the given PID is currently alive (Decision 10).
///
/// Uses `OpenProcess` and `GetExitCodeProcess` through `windows-sys`.
#[cfg(windows)]
pub fn is_process_alive(pid: u32) -> bool {
    use windows_sys::Win32::Foundation::{CloseHandle, ERROR_ACCESS_DENIED, GetLastError, STILL_ACTIVE};
    use windows_sys::Win32::System::Threading::{
        GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
    };

    // SAFETY: OpenProcess is called with PROCESS_QUERY_LIMITED_INFORMATION.
    let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if handle.is_null() {
        // If access denied, the process exists and belongs to another user/elevated.
        // SAFETY: GetLastError is called immediately after failed Win32 call.
        let err = unsafe { GetLastError() };
        return err == ERROR_ACCESS_DENIED;
    }

    let mut exit_code = 0u32;
    // SAFETY: GetExitCodeProcess is called with valid process handle and pointer to u32.
    let res = unsafe { GetExitCodeProcess(handle, &mut exit_code) };
    // SAFETY: CloseHandle is called on valid process handle.
    unsafe {
        CloseHandle(handle);
    }

    res != 0 && exit_code == STILL_ACTIVE as u32
}

#[cfg(not(windows))]
pub fn is_process_alive(pid: u32) -> bool {
    let _ = pid;
    false
}

/// Send a console control break event to a process group (Windows only).
#[cfg(windows)]
pub fn send_ctrl_break(pid: u32) -> Result<(), u32> {
    use windows_sys::Win32::System::Console::{CTRL_BREAK_EVENT, GenerateConsoleCtrlEvent};

    // SAFETY: GenerateConsoleCtrlEvent is called with CTRL_BREAK_EVENT and the target process ID.
    let res = unsafe { GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, pid) };
    if res == 0 {
        // SAFETY: GetLastError is called immediately after a failed Win32 call.
        let err = unsafe { windows_sys::Win32::Foundation::GetLastError() };
        Err(err)
    } else {
        Ok(())
    }
}

#[cfg(not(windows))]
pub fn send_ctrl_break(pid: u32) -> Result<(), u32> {
    let _ = pid;
    Ok(())
}

/// Private (committed) bytes of one process by handle; `None` if Windows will not say.
#[cfg(windows)]
fn private_bytes_of(process: windows_sys::Win32::Foundation::HANDLE) -> Option<u64> {
    use std::mem::size_of;
    use windows_sys::Win32::System::ProcessStatus::{
        K32GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS, PROCESS_MEMORY_COUNTERS_EX,
    };

    // SAFETY: zero is a valid value for this plain struct of integers.
    let mut counters: PROCESS_MEMORY_COUNTERS_EX = unsafe { std::mem::zeroed() };
    counters.cb = size_of::<PROCESS_MEMORY_COUNTERS_EX>() as u32;
    // SAFETY: `process` is a valid process handle and `counters` is writable with exactly the
    // size given; Windows accepts `PROCESS_MEMORY_COUNTERS_EX` cast to `PROCESS_MEMORY_COUNTERS`.
    let ok = unsafe {
        K32GetProcessMemoryInfo(
            process,
            (&mut counters as *mut PROCESS_MEMORY_COUNTERS_EX).cast::<PROCESS_MEMORY_COUNTERS>(),
            counters.cb,
        )
    };
    (ok != 0).then_some(counters.PrivateUsage as u64)
}

/// The gateway process's own private bytes (`None` where it cannot be read).
#[cfg(windows)]
pub fn own_private_bytes() -> Option<u64> {
    use windows_sys::Win32::System::Threading::GetCurrentProcess;
    // SAFETY: GetCurrentProcess returns a pseudo-handle that needs no closing.
    private_bytes_of(unsafe { GetCurrentProcess() })
}

#[cfg(not(windows))]
pub fn own_private_bytes() -> Option<u64> {
    None
}

/// Private bytes of the process with this id (`None` if it cannot be opened or read).
#[cfg(windows)]
pub fn process_private_bytes(pid: u32) -> Option<u64> {
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::Threading::{OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION};

    // SAFETY: OpenProcess is called with the limited query right only.
    let process = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if process.is_null() {
        return None;
    }
    let bytes = private_bytes_of(process);
    // SAFETY: `process` was opened above and is closed once.
    unsafe { CloseHandle(process) };
    bytes
}

#[cfg(not(windows))]
pub fn process_private_bytes(pid: u32) -> Option<u64> {
    let _ = pid;
    None
}

/// How many process ids one job query reads; more than the gateway's agents and their helpers.
#[cfg(windows)]
const MAX_JOB_PIDS: usize = 512;

/// The processes the gateway started (agents and what they started), with their total private
/// bytes: every process in the gateway's own job, itself left out. `None` when the gateway has no
/// job of its own (an in-process server, or not on Windows).
#[cfg(windows)]
pub fn child_processes_memory() -> Option<(usize, u64)> {
    use std::mem::size_of;
    use windows_sys::Win32::System::JobObjects::{JobObjectBasicProcessIdList, QueryInformationJobObject};

    let guard = PROCESS_JOB_GUARD.get()?.as_ref()?;
    // The struct ends in a one-element array, so it is read as a buffer of `usize`: two `u32`
    // counts in the first slot(s), then the ids.
    let header = (2 * size_of::<u32>()).div_ceil(size_of::<usize>());
    let mut buf = vec![0usize; header + MAX_JOB_PIDS];
    // SAFETY: the job handle is owned by the process-lifetime guard, and `buf` is writable for
    // exactly the number of bytes given.
    let ok = unsafe {
        QueryInformationJobObject(
            guard.handle,
            JobObjectBasicProcessIdList,
            buf.as_mut_ptr().cast(),
            (buf.len() * size_of::<usize>()) as u32,
            std::ptr::null_mut(),
        )
    };
    if ok == 0 {
        return None;
    }
    // SAFETY: the buffer is at least 8 bytes and aligned for `u32`; the second `u32` is the
    // number of ids written.
    let listed = unsafe { *buf.as_ptr().cast::<u32>().add(1) } as usize;
    let own = std::process::id();
    let mut count = 0;
    let mut total = 0u64;
    for &raw in buf[header..].iter().take(listed.min(MAX_JOB_PIDS)) {
        let pid = raw as u32;
        if pid != own
            && let Some(bytes) = process_private_bytes(pid)
        {
            count += 1;
            total = total.saturating_add(bytes);
        }
    }
    Some((count, total))
}

#[cfg(not(windows))]
pub fn child_processes_memory() -> Option<(usize, u64)> {
    None
}
