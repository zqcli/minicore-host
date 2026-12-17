//! Private Win32 boundary. No raw handles or attribute storage escape.
#![allow(unsafe_code)]

use super::{command_line, environment, executable, invalid, wide};
use std::{
    cmp::Ordering,
    collections::BTreeMap,
    ffi::OsString,
    io::{self, PipeReader, PipeWriter},
    mem::{size_of, transmute},
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
    path::Path,
    ptr::{from_ref, null, null_mut},
    sync::{Mutex, TryLockError},
    thread::JoinHandle,
    time::Instant,
};
use windows_sys::Win32::{
    Foundation::{
        ERROR_INSUFFICIENT_BUFFER, ERROR_NOT_FOUND, HANDLE, INVALID_HANDLE_VALUE, WAIT_OBJECT_0,
        WAIT_TIMEOUT,
    },
    Globalization::{CSTR_EQUAL, CSTR_GREATER_THAN, CSTR_LESS_THAN, CompareStringOrdinal},
    System::{
        Console::{COORD, HPCON},
        IO::{CancelSynchronousIo, CreateIoCompletionPort, GetQueuedCompletionStatus},
        JobObjects::{
            CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            JOBOBJECT_ASSOCIATE_COMPLETION_PORT, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
            JobObjectAssociateCompletionPortInformation, JobObjectExtendedLimitInformation,
            SetInformationJobObject, TerminateJobObject,
        },
        LibraryLoader::{GetModuleHandleW, GetProcAddress},
        SystemServices::JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO,
        Threading::{
            CREATE_UNICODE_ENVIRONMENT, CreateProcessW, DeleteProcThreadAttributeList,
            EXTENDED_STARTUPINFO_PRESENT, GetExitCodeProcess, InitializeProcThreadAttributeList,
            LPPROC_THREAD_ATTRIBUTE_LIST, PROC_THREAD_ATTRIBUTE_JOB_LIST,
            PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE, PROCESS_INFORMATION, STARTF_USESTDHANDLES,
            STARTUPINFOEXW, UpdateProcThreadAttribute, WaitForSingleObject,
        },
    },
};
use windows_sys::core::{HRESULT, s, w};

type Export = unsafe extern "system" fn() -> isize;
type Create = unsafe extern "system" fn(COORD, HANDLE, HANDLE, u32, *mut HPCON) -> HRESULT;
type Resize = unsafe extern "system" fn(HPCON, COORD) -> HRESULT;
type Close = unsafe extern "system" fn(HPCON);

struct ConPty {
    create: Create,
    resize: Resize,
    close: Close,
}

impl ConPty {
    fn resolve() -> io::Result<Self> {
        // SAFETY: kernel32 is already loaded for the process lifetime. Borrow
        // its handle without searching the filesystem or taking a reference.
        let module = unsafe { GetModuleHandleW(w!("kernel32.dll")) };
        if module.is_null() {
            return Err(io::Error::last_os_error());
        }
        let unsupported = || {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "ConPTY is unavailable on this Windows version",
            )
        };
        // SAFETY: these terminated names identify the exact kernel32 exports
        // whose system calling conventions and signatures are declared above.
        // Resolve all three before creating any resources, including HPCON.
        unsafe {
            let create =
                GetProcAddress(module, s!("CreatePseudoConsole")).ok_or_else(unsupported)?;
            let resize =
                GetProcAddress(module, s!("ResizePseudoConsole")).ok_or_else(unsupported)?;
            let close = GetProcAddress(module, s!("ClosePseudoConsole")).ok_or_else(unsupported)?;
            Ok(Self {
                create: transmute::<Export, Create>(create),
                resize: transmute::<Export, Resize>(resize),
                close: transmute::<Export, Close>(close),
            })
        }
    }
}

fn checked(success: i32) -> io::Result<()> {
    if success == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn hresult(result: i32) -> io::Result<()> {
    if result >= 0 {
        Ok(())
    } else if (result as u32) >> 16 == 0x8007 {
        Err(io::Error::from_raw_os_error(result & 0xffff))
    } else {
        Err(io::Error::other(format!("ConPTY HRESULT {result:#010x}")))
    }
}

fn size(rows: u16, cols: u16) -> io::Result<COORD> {
    let dimension = |n: u16| {
        i16::try_from(n)
            .ok()
            .filter(|&n| n > 0)
            .ok_or_else(|| invalid("invalid console dimension"))
    };
    Ok(COORD {
        X: dimension(cols)?,
        Y: dimension(rows)?,
    })
}

/// Owns one pseudoconsole. Keep draining the output pipe until EOF during drop.
pub struct Console {
    handle: HPCON,
    api: ConPty,
}

impl Console {
    /// Returns the console, its output reader and its input writer.
    pub fn new(rows: u16, cols: u16) -> io::Result<(Self, PipeReader, PipeWriter)> {
        let dimensions = size(rows, cols)?;
        let api = ConPty::resolve()?;
        let (input, writer) = io::pipe()?;
        let (reader, output) = io::pipe()?;
        let mut console = 0;
        // SAFETY: the synchronous pipe ends are live and correctly directed.
        // ConPTY duplicates them and initializes the owned HPCON on success.
        hresult(unsafe {
            (api.create)(
                dimensions,
                input.as_raw_handle(),
                output.as_raw_handle(),
                0,
                &mut console,
            )
        })?;
        Ok((
            Self {
                handle: console,
                api,
            },
            reader,
            writer,
        ))
    }

    /// Resize the console in character cells.
    pub fn resize(&self, rows: u16, cols: u16) -> io::Result<()> {
        let dimensions = size(rows, cols)?;
        // SAFETY: the borrow keeps the HPCON alive throughout this call.
        hresult(unsafe { (self.api.resize)(self.handle, dimensions) })
    }

    /// Start a native executable with an independent kill-on-close Job. The
    /// caller supplies the complete, credential-filtered child environment.
    /// Bare names use absolute parent PATH entries; explicit relative paths
    /// resolve against `cwd`. Only `.exe` images are selected, without a shell.
    pub fn spawn(
        &self,
        command: &str,
        args: &[String],
        cwd: Option<&Path>,
        env: &BTreeMap<String, OsString>,
    ) -> io::Result<Process> {
        let directory = cwd.map(std::path::absolute).transpose()?;
        let image = executable(command, directory.as_deref())?;
        let mut line = command_line(&image, args)?;
        let image = wide(image.as_os_str())?;
        let directory = directory.map(|path| wide(path.as_os_str())).transpose()?;
        let block = environment(env)?;
        let (job, port) = new_job()?;
        let jobs = [job.as_raw_handle()];
        let mut attributes = Attributes::new()?;
        // SAFETY: the Job list is an array of live handles; it and the Job
        // owner outlive the list, including deletion on partial setup failure.
        checked(unsafe {
            UpdateProcThreadAttribute(
                attributes.ptr(),
                0,
                PROC_THREAD_ATTRIBUTE_JOB_LIST as usize,
                jobs.as_ptr().cast(),
                size_of::<HANDLE>(),
                null_mut(),
                null(),
            )
        })?;
        // SAFETY: unlike JOB_LIST, the PSEUDOCONSOLE attribute takes HPCON
        // itself as lpValue. The borrow keeps it alive past list deletion.
        checked(unsafe {
            UpdateProcThreadAttribute(
                attributes.ptr(),
                0,
                PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE as usize,
                self.handle as *const _,
                size_of::<HPCON>(),
                null_mut(),
                null(),
            )
        })?;
        let mut startup = STARTUPINFOEXW::default();
        startup.StartupInfo.cb = size_of::<STARTUPINFOEXW>() as u32;
        // Leave all three handles null so ConPTY supplies them. Without this
        // flag, Windows can copy the parent's redirected streams into the child.
        startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
        startup.lpAttributeList = attributes.ptr();
        let mut info = PROCESS_INFORMATION::default();
        // SAFETY: all strings are terminated, the command buffer is writable,
        // the Unicode environment is double-terminated and STARTUPINFOEXW and
        // its attributes stay live. No handles are inherited. Job assignment
        // and console attachment are part of creation, before user code runs.
        checked(unsafe {
            CreateProcessW(
                image.as_ptr(),
                line.as_mut_ptr(),
                null(),
                null(),
                0,
                EXTENDED_STARTUPINFO_PRESENT | CREATE_UNICODE_ENVIRONMENT,
                block.as_ptr().cast(),
                directory.as_ref().map_or(null(), |path| path.as_ptr()),
                from_ref(&startup).cast(),
                &mut info,
            )
        })?;
        // SAFETY: successful creation transferred two distinct valid handles.
        // Adopt each exactly once; no fallible setup remains after creation.
        let root = unsafe { OwnedHandle::from_raw_handle(info.hProcess) };
        // SAFETY: the primary thread handle is unused and solely ours to close.
        drop(unsafe { OwnedHandle::from_raw_handle(info.hThread) });
        Ok(Process {
            job,
            port,
            root,
            empty: Mutex::new(false),
        })
    }
}

impl Drop for Console {
    fn drop(&mut self) {
        // SAFETY: this unique owner closes its HPCON exactly once.
        unsafe { (self.api.close)(self.handle) };
    }
}

// Word-aligned opaque allocation, initialized in place and never resized.
struct Attributes(Vec<usize>);

impl Attributes {
    fn new() -> io::Result<Self> {
        let mut bytes = 0;
        // SAFETY: documented size probe with a null list and writable size.
        unsafe { InitializeProcThreadAttributeList(null_mut(), 2, 0, &mut bytes) };
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) || bytes == 0 {
            return Err(error);
        }
        let mut storage = vec![0usize; bytes.div_ceil(size_of::<usize>())];
        // SAFETY: the buffer has at least the probed size for two entries.
        checked(unsafe {
            InitializeProcThreadAttributeList(storage.as_mut_ptr().cast(), 2, 0, &mut bytes)
        })?;
        Ok(Self(storage))
    }

    fn ptr(&mut self) -> LPPROC_THREAD_ATTRIBUTE_LIST {
        self.0.as_mut_ptr().cast()
    }
}

impl Drop for Attributes {
    fn drop(&mut self) {
        // SAFETY: only successfully initialized lists reach Drop, and the
        // backing allocation remains live until deletion returns.
        unsafe { DeleteProcThreadAttributeList(self.ptr()) };
    }
}

fn own(raw: HANDLE) -> io::Result<OwnedHandle> {
    if raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: both callers transfer fresh handles whose only failure is NULL.
    Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

fn new_job() -> io::Result<(OwnedHandle, OwnedHandle)> {
    // SAFETY: default security, unnamed Job; no caller buffers are supplied.
    let job = own(unsafe { CreateJobObjectW(null(), null()) })?;
    let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    // SAFETY: the Job is live and this information class copies `limits`.
    checked(unsafe {
        SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            from_ref(&limits).cast(),
            size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        )
    })?;
    // SAFETY: INVALID_HANDLE_VALUE and a null existing port request a new port.
    let port = own(unsafe { CreateIoCompletionPort(INVALID_HANDLE_VALUE, null_mut(), 0, 0) })?;
    let association = JOBOBJECT_ASSOCIATE_COMPLETION_PORT {
        CompletionKey: job.as_raw_handle(),
        CompletionPort: port.as_raw_handle(),
    };
    // SAFETY: both owned handles are live. Windows copies the association;
    // the completion key is opaque and will never be dereferenced.
    checked(unsafe {
        SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectAssociateCompletionPortInformation,
            from_ref(&association).cast(),
            size_of::<JOBOBJECT_ASSOCIATE_COMPLETION_PORT>() as u32,
        )
    })?;
    Ok((job, port))
}

/// Owns the root and its entire Job. Dropping closes the only Job handle,
/// triggering kill-on-close; use `terminate_and_wait` for confirmed cleanup.
pub struct Process {
    job: OwnedHandle,
    port: OwnedHandle,
    root: OwnedHandle,
    empty: Mutex<bool>,
}

impl Process {
    /// Report only root status. Also drain a bounded batch of Job notifications
    /// so long-running shells don't retain packets for every past descendant.
    pub fn try_wait(&self) -> io::Result<Option<i32>> {
        // A concurrent terminator is already draining the port. Never block
        // root observation on its wait or on a continuously busy Job.
        let mut empty = match self.empty.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => return self.wait_root(0),
            Err(TryLockError::Poisoned(_)) => {
                return Err(io::Error::other("Job completion waiter panicked"));
            }
        };
        if !*empty {
            for _ in 0..256 {
                match self.packet(0)? {
                    None => break,
                    Some(JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO) => {
                        *empty = true;
                        break;
                    }
                    Some(_) => {}
                }
            }
        }
        drop(empty);
        self.wait_root(0)
    }

    fn wait_root(&self, millis: u32) -> io::Result<Option<i32>> {
        // SAFETY: this is the retained CreateProcess handle with SYNCHRONIZE.
        match unsafe { WaitForSingleObject(self.root.as_raw_handle(), millis) } {
            WAIT_OBJECT_0 => {
                let mut code = 0;
                // SAFETY: live query handle and a writable exit-code output.
                // The prior wait disambiguates an actual exit code of 259.
                checked(unsafe { GetExitCodeProcess(self.root.as_raw_handle(), &mut code) })?;
                Ok(Some(code as i32))
            }
            WAIT_TIMEOUT => Ok(None),
            _ => Err(io::Error::last_os_error()),
        }
    }

    /// Terminate the Job and confirm both ACTIVE_PROCESS_ZERO and root exit.
    /// Only one thread may consume completion packets at a time.
    pub fn terminate_and_wait(&self, deadline: Instant) -> io::Result<i32> {
        let mut empty = self.empty.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => io::Error::from(io::ErrorKind::WouldBlock),
            TryLockError::Poisoned(_) => io::Error::other("Job completion waiter panicked"),
        })?;
        if !*empty {
            // SAFETY: the Job is privately owned and has terminate rights.
            checked(unsafe { TerminateJobObject(self.job.as_raw_handle(), 1) })?;
            while !*empty {
                let millis = remaining(deadline);
                if millis == 0 {
                    return Err(timeout());
                }
                *empty =
                    self.packet(millis)?.ok_or_else(timeout)? == JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO;
            }
        }
        self.wait_root(remaining(deadline))?.ok_or_else(timeout)
    }

    fn packet(&self, millis: u32) -> io::Result<Option<u32>> {
        let (mut code, mut key, mut payload) = (0, 0, null_mut());
        // SAFETY: this private port stays open and all output pointers
        // refer to writable locals. Job payloads are never dereferenced.
        let received = unsafe {
            GetQueuedCompletionStatus(
                self.port.as_raw_handle(),
                &mut code,
                &mut key,
                &mut payload,
                millis,
            )
        };
        if received == 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(WAIT_TIMEOUT as i32) && payload.is_null() {
                return Ok(None);
            }
            return Err(error);
        }
        if key != self.job.as_raw_handle() as usize {
            return Err(io::Error::other("unexpected Job completion key"));
        }
        if code == JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO && !payload.is_null() {
            return Err(io::Error::other("invalid ACTIVE_PROCESS_ZERO payload"));
        }
        Ok(Some(code))
    }
}

fn remaining(deadline: Instant) -> u32 {
    deadline
        .saturating_duration_since(Instant::now())
        .as_nanos()
        .div_ceil(1_000_000)
        .min(u128::from(u32::MAX - 1)) as u32
}

fn timeout() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "Job and root exit not confirmed before deadline",
    )
}

/// Request cancellation of pending synchronous I/O on a dedicated writer.
/// No pending operation is a normal race. This does not join the thread.
pub fn cancel_write(thread: &JoinHandle<()>) -> io::Result<()> {
    // SAFETY: JoinHandle keeps the target thread handle live for this call.
    if unsafe { CancelSynchronousIo(thread.as_raw_handle()) } == 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(ERROR_NOT_FOUND as i32) {
            return Err(error);
        }
    }
    Ok(())
}

pub(super) fn compare_names(a: &[u16], b: &[u16]) -> io::Result<Ordering> {
    let length =
        |name: &[u16]| i32::try_from(name.len()).map_err(|_| invalid("environment name too long"));
    let (alen, blen) = (length(a)?, length(b)?);
    // SAFETY: both pointers are valid for their explicit UTF-16 lengths.
    match unsafe { CompareStringOrdinal(a.as_ptr(), alen, b.as_ptr(), blen, 1) } {
        CSTR_LESS_THAN => Ok(Ordering::Less),
        CSTR_GREATER_THAN => Ok(Ordering::Greater),
        CSTR_EQUAL => Ok(Ordering::Equal),
        _ => Err(io::Error::last_os_error()),
    }
}
