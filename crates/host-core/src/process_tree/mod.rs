//! Shared containment and positive completion evidence for native child trees.
use process_wrap::tokio::{ChildWrapper, CommandWrap};
use std::io;

#[cfg(windows)]
pub(crate) mod windows_job;

pub(crate) fn wrap_scope(command: &mut CommandWrap) {
    #[cfg(unix)]
    command.wrap(process_wrap::tokio::ProcessGroup::leader());
    #[cfg(windows)]
    {
        // Keep the root suspended until our own Job completion port is bound
        // and its monitor is ready. The wrapper preserves explicit suspension.
        command.wrap(process_wrap::tokio::CreationFlags(
            windows_sys::Win32::System::Threading::CREATE_SUSPENDED,
        ));
        command.wrap(process_wrap::tokio::JobObject);
    }
}

pub(crate) fn stop_scope(child: &mut Box<dyn ChildWrapper>, pid: u32) -> io::Result<()> {
    #[cfg(unix)]
    {
        let _ = child;
        match stop_group(pid) {
            Ok(()) => Ok(()),
            // Darwin skips zombies when signalling a still-existing group and
            // returns EPERM when only zombies remain; finish_scope confirms
            // actual ESRCH or surfaces any lasting permission failure.
            #[cfg(target_os = "macos")]
            Err(error) if error.raw_os_error() == Some(nix::errno::Errno::EPERM as i32) => Ok(()),
            Err(error) => Err(error),
        }
    }
    #[cfg(windows)]
    {
        let _ = pid;
        child.start_kill()
    }
}

#[cfg(unix)]
fn stop_group(pid: u32) -> io::Result<()> {
    use nix::{errno::Errno, sys::signal::Signal, unistd::Pid};
    match nix::sys::signal::killpg(Pid::from_raw(pid as i32), Signal::SIGKILL) {
        Ok(()) | Err(Errno::ESRCH) => Ok(()),
        Err(error) => Err(io::Error::from_raw_os_error(error as i32)),
    }
}

#[cfg(unix)]
pub(crate) async fn finish_scope(pid: u32) -> io::Result<bool> {
    for _ in 0..25 {
        let observation = match probe_group(pid) {
            Ok(true) => return Ok(true),
            // The leader has been reaped. Stop members that a fork may have
            // added after the first group signal's member snapshot.
            Ok(false) => stop_group(pid),
            Err(error) => Err(error),
        };
        match observation {
            Ok(()) => {}
            // Darwin filters zombies when signalling a still-existing group.
            // EPERM remains unconfirmed until an actual later ESRCH; a lasting
            // permission failure is returned by the final probe below.
            #[cfg(target_os = "macos")]
            Err(error) if error.raw_os_error() == Some(nix::errno::Errno::EPERM as i32) => {}
            Err(error) => return Err(error),
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    probe_group(pid)
}

#[cfg(unix)]
fn probe_group(pid: u32) -> io::Result<bool> {
    use nix::{errno::Errno, unistd::Pid};
    match nix::sys::signal::killpg(Pid::from_raw(pid as i32), None) {
        Ok(()) => Ok(false),
        Err(Errno::ESRCH) => Ok(true),
        Err(error) => Err(io::Error::from_raw_os_error(error as i32)),
    }
}

#[cfg(all(test, unix))]
mod scope_tests {
    use super::{finish_scope, probe_group, stop_group};
    use nix::{errno::Errno, sys::signal::kill, unistd::Pid};
    use std::{process::Stdio, time::Duration};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

    struct GroupBackstop(u32);

    impl Drop for GroupBackstop {
        fn drop(&mut self) {
            let _ = stop_group(self.0);
        }
    }

    #[tokio::test]
    async fn final_scope_cleanup_stops_live_members_after_the_leader_was_reaped() {
        // A real exited leader leaves a live member holding both pipes. This
        // exercises the final cleanup condition, without claiming to control
        // the kernel's timing when an initial group signal races with fork.
        let mut child = tokio::process::Command::new("/bin/bash")
            .args([
                "--noprofile",
                "--norc",
                "-c",
                "sleep 30 & printf '%s\\n' \"$!\"",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        let _backstop = GroupBackstop(pid);
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut stderr = child.stderr.take().unwrap();
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(5), stdout.read_line(&mut line))
            .await
            .expect("background member did not publish its actual PID")
            .unwrap();
        let member = Pid::from_raw(line.trim().parse().unwrap());
        let leader = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .expect("leader did not exit")
            .unwrap();
        assert!(leader.success());
        assert_eq!(kill(member, None), Ok(()));
        assert!(!probe_group(pid).unwrap());

        let drain = async {
            let mut out = Vec::new();
            let mut err = Vec::new();
            tokio::try_join!(stdout.read_to_end(&mut out), stderr.read_to_end(&mut err)).unwrap();
            assert!(out.is_empty() && err.is_empty());
        };
        let (confirmed, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(finish_scope(pid), drain)
        })
        .await
        .expect("final cleanup did not close the actual member's pipes");
        assert!(confirmed.unwrap());
        assert_eq!(kill(member, None), Err(Errno::ESRCH));
        assert!(probe_group(pid).unwrap());
    }
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use super::{finish_scope, probe_group};
    use nix::errno::Errno;
    use std::{
        os::unix::process::CommandExt,
        process::{Child, Command, Stdio},
        time::Duration,
    };

    struct UnreapedChild(Child);

    impl Drop for UnreapedChild {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    #[tokio::test]
    async fn darwin_group_permission_error_requires_actual_reaping_before_confirmation() {
        // Keep an actual exited process unreaped: Darwin still has its process
        // group but filters its sole zombie member when probing killpg(..., 0).
        let mut child = UnreapedChild(
            Command::new("/bin/bash")
                .args(["--noprofile", "--norc", "-c", "exit 0"])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .process_group(0)
                .spawn()
                .unwrap(),
        );
        let pid = child.0.id();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match probe_group(pid) {
                    Err(error) if error.raw_os_error() == Some(Errno::EPERM as i32) => break,
                    Ok(false) => tokio::time::sleep(Duration::from_millis(5)).await,
                    result => panic!("unexpected unreaped process group state: {result:?}"),
                }
            }
        })
        .await
        .expect("the real child did not reach Darwin's unreaped group state");

        let error = finish_scope(pid).await.unwrap_err();
        assert_eq!(error.raw_os_error(), Some(Errno::EPERM as i32));

        let confirmation = finish_scope(pid);
        tokio::pin!(confirmation);
        assert!(
            tokio::time::timeout(Duration::from_millis(40), &mut confirmation)
                .await
                .is_err(),
            "an unreaped group must not be reported as absent"
        );
        assert!(child.0.wait().unwrap().success());
        assert!(confirmation.await.unwrap());
    }
}
