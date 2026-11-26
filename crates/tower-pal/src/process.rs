use crate::{ProcessIdentity, process_identity, uid};
use std::{io, path::PathBuf};

pub struct ProcessInfo {
    pub identity: ProcessIdentity,
    pub argv: Vec<String>,
    pub cwd: PathBuf,
    pub tower_agent: Option<String>,
}
#[cfg(target_os = "linux")]
pub fn processes() -> io::Result<Vec<u32>> {
    use std::os::unix::fs::MetadataExt;
    Ok(std::fs::read_dir("/proc")?
        .take(50000)
        .filter_map(|e| {
            let e = e.ok()?;
            let pid = e.file_name().to_str()?.parse().ok()?;
            (e.metadata().ok()?.uid() == uid()).then_some(pid)
        })
        .collect())
}
#[cfg(target_os = "macos")]
pub fn processes() -> io::Result<Vec<u32>> {
    libproc::processes::pids_by_type(libproc::processes::ProcFilter::ByUID { uid: uid() })
}
#[cfg(target_os = "linux")]
pub fn inspect_process(pid: u32) -> io::Result<ProcessInfo> {
    use std::io::Read;
    let identity = process_identity(pid)?;
    let root = PathBuf::from(format!("/proc/{pid}"));
    let read = |name: &str| -> io::Result<Vec<u8>> {
        let mut data = Vec::new();
        std::fs::File::open(root.join(name))?
            .take(256 * 1024)
            .read_to_end(&mut data)?;
        Ok(data)
    };
    let argv = read("cmdline")?
        .split(|b| *b == 0)
        .filter(|b| !b.is_empty())
        .take(256)
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .collect();
    let tower_agent = read("environ")?.split(|b| *b == 0).find_map(|b| {
        b.strip_prefix(b"TOWER_AGENT_ID=")
            .map(|s| String::from_utf8_lossy(s).into_owned())
    });
    let cwd = std::fs::read_link(root.join("cwd"))?;
    if process_identity(pid)?.start_time != identity.start_time {
        return Err(io::Error::other("Process changed during inspection"));
    }
    Ok(ProcessInfo {
        identity,
        argv,
        cwd,
        tower_agent,
    })
}
#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
pub fn inspect_process(pid: u32) -> io::Result<ProcessInfo> {
    let identity = process_identity(pid)?;
    let raw = i32::try_from(pid).map_err(io::Error::other)?;
    let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, raw];
    let mut bytes = vec![0u8; 256 * 1024];
    let mut len = bytes.len();
    // SAFETY: sysctl writes at most the `len` bytes of `bytes` it is given,
    // and reports how many it wrote. Only those are parsed.
    if unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            3,
            bytes.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    bytes.truncate(len);
    let (argv, tower_agent) = mac_arguments(&bytes)?;
    let mut info = std::mem::MaybeUninit::<libc::proc_vnodepathinfo>::zeroed();
    let size = std::mem::size_of::<libc::proc_vnodepathinfo>();
    // SAFETY: the buffer is one proc_vnodepathinfo and `size` is its length.
    // A short result is rejected below.
    if unsafe {
        libc::proc_pidinfo(
            raw,
            libc::PROC_PIDVNODEPATHINFO,
            0,
            info.as_mut_ptr().cast(),
            size as i32,
        )
    } != size as i32
    {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the structure was zeroed, which is a valid value, and
    // proc_pidinfo reported that it filled all of it.
    let info = unsafe { info.assume_init() };
    let bytes = info
        .pvi_cdir
        .vip_path
        .as_flattened()
        .iter()
        .take_while(|b| **b != 0)
        .map(|b| *b as u8)
        .collect::<Vec<_>>();
    let cwd = PathBuf::from(String::from_utf8(bytes).map_err(io::Error::other)?);
    if process_identity(pid)?.start_time != identity.start_time {
        return Err(io::Error::other("Process changed during inspection"));
    }
    Ok(ProcessInfo {
        identity,
        argv,
        cwd,
        tower_agent,
    })
}
/// Paths of the regular files `pid` holds open.
#[cfg(target_os = "linux")]
pub fn open_files(pid: u32) -> io::Result<Vec<PathBuf>> {
    Ok(std::fs::read_dir(format!("/proc/{pid}/fd"))?
        .take(65536)
        .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
        .filter(|path| path.is_absolute())
        .collect())
}
/// Paths of the regular files `pid` holds open.
#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
pub fn open_files(pid: u32) -> io::Result<Vec<PathBuf>> {
    use std::os::unix::ffi::OsStrExt;
    #[repr(C)]
    struct VnodeFdInfoWithPath {
        file: [u8; 24],
        path: libc::vnode_info_path,
    }
    const PROC_PIDFDVNODEPATHINFO: libc::c_int = 2;
    let raw = i32::try_from(pid).map_err(io::Error::other)?;
    let mut fds = vec![
        libc::proc_fdinfo {
            proc_fd: 0,
            proc_fdtype: 0
        };
        4096
    ];
    let entry = std::mem::size_of::<libc::proc_fdinfo>();
    // SAFETY: proc_pidinfo fills at most the supplied buffer, whose length in
    // bytes it is given, and returns the bytes written.
    let written = unsafe {
        libc::proc_pidinfo(
            raw,
            libc::PROC_PIDLISTFDS,
            0,
            fds.as_mut_ptr().cast(),
            (fds.len() * entry) as libc::c_int,
        )
    };
    if written <= 0 {
        return Err(io::Error::last_os_error());
    }
    fds.truncate(written as usize / entry);
    let mut paths = Vec::new();
    for fd in fds {
        if fd.proc_fdtype != libc::PROX_FDTYPE_VNODE as u32 {
            continue;
        }
        let mut info = std::mem::MaybeUninit::<VnodeFdInfoWithPath>::zeroed();
        let size = std::mem::size_of::<VnodeFdInfoWithPath>() as libc::c_int;
        // SAFETY: the buffer is one VnodeFdInfoWithPath, laid out as the kernel's
        // vnode_fdinfowithpath, and `size` is its length.
        if unsafe {
            libc::proc_pidfdinfo(
                raw,
                fd.proc_fd,
                PROC_PIDFDVNODEPATHINFO,
                info.as_mut_ptr().cast(),
                size,
            )
        } != size
        {
            continue;
        }
        // SAFETY: the structure was zeroed, which is a valid value, and
        // proc_pidfdinfo reported that it filled all of it.
        let info = unsafe { info.assume_init() };
        let bytes = info
            .path
            .vip_path
            .as_flattened()
            .iter()
            .take_while(|b| **b != 0)
            .map(|b| *b as u8)
            .collect::<Vec<_>>();
        paths.push(PathBuf::from(std::ffi::OsStr::from_bytes(&bytes)));
    }
    Ok(paths)
}
#[cfg(any(target_os = "macos", test))]
fn mac_arguments(bytes: &[u8]) -> io::Result<(Vec<String>, Option<String>)> {
    let argc = i32::from_ne_bytes(
        bytes
            .get(..4)
            .ok_or_else(|| io::Error::other("Short process args"))?
            .try_into()
            .map_err(io::Error::other)?,
    );
    if !(0..=256).contains(&argc) {
        return Err(io::Error::other("Process argument limit"));
    }
    let mut rest = &bytes[4..];
    let end = rest
        .iter()
        .position(|b| *b == 0)
        .ok_or_else(|| io::Error::other("Missing executable terminator"))?;
    rest = &rest[end + 1..];
    while rest.first() == Some(&0) {
        rest = &rest[1..];
    }
    let mut argv = Vec::new();
    for _ in 0..argc {
        let end = rest
            .iter()
            .position(|b| *b == 0)
            .ok_or_else(|| io::Error::other("Truncated process argument"))?;
        argv.push(String::from_utf8_lossy(&rest[..end]).into_owned());
        rest = &rest[end + 1..];
    }
    let tower_agent = rest.split(|b| *b == 0).find_map(|s| {
        s.strip_prefix(b"TOWER_AGENT_ID=")
            .map(|s| String::from_utf8_lossy(s).into_owned())
    });
    Ok((argv, tower_agent))
}
pub fn terminate_process(pid: u32, start: u64) -> io::Result<()> {
    signal_process(pid, start, rustix::process::Signal::TERM)
}
pub fn force_terminate_process(pid: u32, start: u64) -> io::Result<()> {
    signal_process(pid, start, rustix::process::Signal::KILL)
}
fn signal_process(pid: u32, start: u64, signal: rustix::process::Signal) -> io::Result<()> {
    let process = rustix::process::Pid::from_raw(i32::try_from(pid).map_err(io::Error::other)?)
        .ok_or_else(|| io::Error::other("Invalid PID"))?;
    #[cfg(target_os = "linux")]
    let handle = rustix::process::pidfd_open(process, rustix::process::PidfdFlags::empty())?;
    if process_identity(pid)?.start_time != start {
        return Err(io::Error::other("Process incarnation changed"));
    }
    #[cfg(target_os = "linux")]
    {
        rustix::process::pidfd_send_signal(&handle, signal).map_err(io::Error::from)
    }
    #[cfg(target_os = "macos")]
    {
        rustix::process::kill_process(process, signal).map_err(io::Error::from)
    }
}

/// Resolves when one process incarnation exits, without polling.
pub struct ProcessExit(Option<tokio::io::unix::AsyncFd<std::os::fd::OwnedFd>>);
impl ProcessExit {
    /// Watch `pid` if it is still the incarnation that started at `start`.
    /// A process that is already gone resolves immediately.
    pub fn watch(pid: u32, start: u64) -> io::Result<Self> {
        let Some(handle) = exit_handle(pid)? else {
            return Ok(Self(None));
        };
        // The handle pins the PID, so a matching start time names this incarnation.
        match process_identity(pid) {
            Ok(identity) if identity.start_time == start => {}
            _ => return Ok(Self(None)),
        }
        Ok(Self(Some(register(handle)?)))
    }
    pub async fn exited(self) {
        if let Some(handle) = self.0 {
            let _ = handle.readable().await;
        }
    }
}
#[allow(unsafe_code)]
fn register(
    handle: std::os::fd::OwnedFd,
) -> io::Result<tokio::io::unix::AsyncFd<std::os::fd::OwnedFd>> {
    // SAFETY: the OwnedFd keeps the descriptor open until AsyncFd deregisters and drops it.
    unsafe {
        tokio::io::unix::AsyncFd::register_with_interest(handle, tokio::io::Interest::READABLE)
    }
    .map_err(io::Error::from)
}
#[cfg(target_os = "linux")]
fn exit_handle(pid: u32) -> io::Result<Option<std::os::fd::OwnedFd>> {
    let Some(process) =
        rustix::process::Pid::from_raw(i32::try_from(pid).map_err(io::Error::other)?)
    else {
        return Err(io::Error::other("Invalid PID"));
    };
    match rustix::process::pidfd_open(process, rustix::process::PidfdFlags::NONBLOCK) {
        Ok(handle) => Ok(Some(handle)),
        Err(rustix::io::Errno::SRCH) => Ok(None),
        Err(e) => Err(e.into()),
    }
}
#[cfg(target_os = "macos")]
fn exit_handle(pid: u32) -> io::Result<Option<std::os::fd::OwnedFd>> {
    use nix::sys::event::{EvFlags, EventFilter, FilterFlag, KEvent, Kqueue};
    let queue = Kqueue::new()?;
    let change = KEvent::new(
        pid as usize,
        EventFilter::EVFILT_PROC,
        EvFlags::EV_ADD | EvFlags::EV_ONESHOT,
        FilterFlag::NOTE_EXIT,
        0,
        0,
    );
    let zero = nix::libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    match queue.kevent(&[change], &mut [], Some(zero)) {
        Ok(_) => Ok(Some(queue.into())),
        Err(nix::errno::Errno::ESRCH) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn inspecting_a_script_preserves_arguments_and_open_files() {
        use std::io::BufRead;
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("tower-test-agent");
        let data = dir.path().join("transcript");
        std::fs::write(&data, "").unwrap();
        std::fs::write(&script, "#!/bin/sh\nexec 3<\"$1\"\necho ready\nread line\n").unwrap();
        crate::make_executable(&script).unwrap();
        let mut child = std::process::Command::new(&script)
            .arg(&data)
            .current_dir(dir.path())
            .env_clear()
            .env("TOWER_AGENT_ID", "inspection-test")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut ready = String::new();
        std::io::BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        let inspected = super::inspect_process(child.id());
        let files = super::open_files(child.id());
        drop(child.stdin.take());
        child.wait().unwrap();
        let inspected = inspected.unwrap();
        assert!(
            inspected
                .argv
                .iter()
                .take(2)
                .any(|arg| std::path::Path::new(arg) == script)
        );
        assert_eq!(inspected.cwd, dir.path().canonicalize().unwrap());
        #[cfg(target_os = "linux")]
        assert_eq!(inspected.tower_agent.as_deref(), Some("inspection-test"));
        assert!(files.unwrap().contains(&data.canonicalize().unwrap()));
    }
    #[tokio::test]
    async fn process_exit_resolves_when_the_watched_incarnation_ends() {
        let mut child = std::process::Command::new("sleep")
            .arg("0.2")
            .spawn()
            .unwrap();
        let pid = child.id();
        let start = super::process_identity(pid).unwrap().start_time;
        let wrong = super::ProcessExit::watch(pid, start.wrapping_add(1)).unwrap();
        tokio::time::timeout(std::time::Duration::from_millis(50), wrong.exited())
            .await
            .unwrap();
        let exit = super::ProcessExit::watch(pid, start).unwrap();
        let waiter = tokio::spawn(exit.exited());
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!waiter.is_finished());
        tokio::task::spawn_blocking(move || child.wait())
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
            .await
            .unwrap()
            .unwrap();
    }
    #[test]
    fn mac_empty_arguments_do_not_consume_the_ownership_marker() {
        let mut bytes = 3i32.to_ne_bytes().to_vec();
        bytes.extend_from_slice(
            b"/bin/codex\0\0\0codex\0\0prompt\0TOWER_AGENT_ID=owned\0OTHER=value\0",
        );
        let (argv, id) = super::mac_arguments(&bytes).unwrap();
        assert_eq!(argv, ["codex", "", "prompt"]);
        assert_eq!(id.as_deref(), Some("owned"));
    }
}
