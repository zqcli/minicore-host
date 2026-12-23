#[cfg(unix)]
pub(super) use crate::process_tree::finish_scope;
pub(super) use crate::process_tree::{stop_scope, wrap_scope};
use process_wrap::tokio::ChildWrapper;
use std::{io, process::ExitStatus};
use tokio::{io::AsyncRead, process::Command};

type OutputReader = Box<dyn AsyncRead + Unpin + Send>;

#[cfg(unix)]
pub(super) fn shell_command() -> io::Result<Command> {
    Ok(Command::new("/bin/bash"))
}

#[cfg(windows)]
pub(super) fn shell_command() -> io::Result<Command> {
    use std::path::PathBuf;

    let inherited = std::env::var_os("PATH").unwrap_or_default();
    let mut candidates = Vec::new();
    for directory in std::env::split_paths(&inherited).filter(|path| path.is_absolute()) {
        candidates.push(directory.join("bash.exe"));
        candidates.push(directory.join("../bin/bash.exe"));
        candidates.push(directory.join("../usr/bin/bash.exe"));
    }
    for name in ["ProgramFiles", "ProgramFiles(x86)", "LocalAppData"] {
        if let Some(root) = std::env::var_os(name).map(PathBuf::from) {
            candidates.push(root.join("Git/bin/bash.exe"));
            candidates.push(root.join("Programs/Git/bin/bash.exe"));
        }
    }
    for executable in candidates {
        let Some(directory) = executable.parent() else {
            continue;
        };
        // The Windows system bash.exe launches WSL, outside this native job.
        // Bind an installed MSYS Bash and its utilities, never a workspace name.
        let utilities = [directory.to_path_buf(), directory.join("../usr/bin")]
            .into_iter()
            .find(|path| path.join("msys-2.0.dll").is_file());
        if !executable.is_file() || utilities.is_none() {
            continue;
        }
        let executable = std::fs::canonicalize(executable)?;
        let utilities = std::fs::canonicalize(utilities.expect("checked utilities"))?;
        let paths = std::iter::once(utilities).chain(std::env::split_paths(&inherited));
        let path = std::env::join_paths(paths).map_err(io::Error::other)?;
        let mut command = Command::new(executable);
        command.env("PATH", path);
        return Ok(command);
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        "Git Bash is not installed or available in PATH",
    ))
}

pub(super) fn exit_signal(status: &ExitStatus) -> Option<i32> {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        status.signal()
    }
    #[cfg(windows)]
    {
        let _ = status;
        None
    }
}

#[cfg(unix)]
pub(super) struct Capture;

#[cfg(unix)]
impl Capture {
    pub(super) async fn new() -> io::Result<Self> {
        Ok(Self)
    }

    pub(super) fn configure(&mut self, command: &mut Command) {
        command
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
    }

    pub(super) fn take_readers(
        self,
        child: &mut Box<dyn ChildWrapper>,
    ) -> (OutputReader, OutputReader) {
        (
            Box::new(child.stdout().take().expect("configured stdout pipe")),
            Box::new(child.stderr().take().expect("configured stderr pipe")),
        )
    }
}

#[cfg(windows)]
pub(super) struct Capture {
    stdout: PipeEnds,
    stderr: PipeEnds,
}

#[cfg(windows)]
struct PipeEnds {
    server: tokio::net::windows::named_pipe::NamedPipeServer,
    client: Option<std::fs::File>,
}

#[cfg(windows)]
impl Capture {
    pub(super) async fn new() -> io::Result<Self> {
        let stdout = capture_pipe("stdout")?;
        let stderr = capture_pipe("stderr")?;
        tokio::try_join!(stdout.server.connect(), stderr.server.connect())?;
        Ok(Self { stdout, stderr })
    }

    pub(super) fn configure(&mut self, command: &mut Command) {
        command
            .stdout(self.stdout.client.take().expect("owned stdout client"))
            .stderr(self.stderr.client.take().expect("owned stderr client"));
    }

    pub(super) fn take_readers(
        self,
        _: &mut Box<dyn ChildWrapper>,
    ) -> (OutputReader, OutputReader) {
        (Box::new(self.stdout.server), Box::new(self.stderr.server))
    }
}

#[cfg(windows)]
fn capture_pipe(stream: &str) -> io::Result<PipeEnds> {
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::net::windows::named_pipe::{PipeMode, ServerOptions};

    static NEXT_PIPE: AtomicU64 = AtomicU64::new(1);
    let id = NEXT_PIPE.fetch_add(1, Ordering::Relaxed);
    let name = format!(
        r"\\.\pipe\minicore-host-{}-{id}-{stream}",
        std::process::id()
    );
    // Adapted from minicore-agent: own asynchronous server readers so cancelling
    // an incomplete drain never leaves a blocking inherited-pipe read task.
    let server = ServerOptions::new()
        .pipe_mode(PipeMode::Byte)
        .access_outbound(false)
        .first_pipe_instance(true)
        .create(&name)?;
    let client = std::fs::OpenOptions::new().write(true).open(name)?;
    Ok(PipeEnds {
        server,
        client: Some(client),
    })
}
