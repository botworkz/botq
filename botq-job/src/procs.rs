//! The job's processes, all of them: this is the pod's first process, so whatever a job leaves
//! behind is its child in the end. What the API starts by exec isn't: a job of the same user can get
//! into it all the same, so it goes too when the job's own command has ended, and the API asks again.

use std::{
    collections::{HashMap, HashSet},
    ffi::CStr,
    fs, io,
    os::unix::{fs::MetadataExt, process::ExitStatusExt},
    path::Path,
    process::ExitStatus,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread::sleep,
    time::{Duration, Instant},
};

use nix::{
    sys::{
        prctl,
        signal::{kill, Signal},
        wait::{waitpid, WaitPidFlag, WaitStatus},
    },
    unistd::{geteuid, Pid},
};
use signal_hook::consts::SIGTERM;

pub const LOOK: Duration = Duration::from_millis(50);

/// The name of the pod's first process once the job has ended. Any process can read it, and none but
/// that one can change it: a file could be the job's.
const ENDED: &CStr = c"job-ended";

/// So that no other process of this user can write to this one's memory or take what it has open. Until
/// this is called one could: in the images the program can't be read by its user (0711, root's), and then
/// the kernel starts it so.
pub fn close_to_others() -> io::Result<()> {
    Ok(prctl::set_dumpable(false)?)
}

/// Whether this program is as every image has to have it: one that its user can read is open to the job from its
/// start until `close_to_others`. Of a job that is root nothing can be kept, so there it makes no difference.
pub fn is_closed() -> io::Result<()> {
    if geteuid().is_root() || fs::File::open("/proc/self/exe").is_err() {
        return Ok(());
    }
    Err(io::Error::other(
        "the job could read this program: in the image it has to be root's, with mode 0711",
    ))
}

/// Said by the first process, by its first thread, when nothing of the job's runs any more.
pub fn say_ended() -> io::Result<()> {
    Ok(prctl::set_name(ENDED)?)
}

/// Whether it has said so.
pub fn has_ended(first: u32) -> bool {
    let name = fs::read(format!("/proc/{first}/comm")).unwrap_or_default();
    name.strip_suffix(b"\n") == Some(ENDED.to_bytes())
}

pub struct Procs {
    asked: Arc<AtomicBool>,
}

impl Procs {
    pub fn new() -> io::Result<Procs> {
        // By a handler and not by a mask, which what is started here would have too.
        let asked = Arc::new(AtomicBool::new(false));
        signal_hook::flag::register(SIGTERM, asked.clone())?;
        // As the pod's first process it is so anyway.
        prctl::set_child_subreaper(true)?;
        Ok(Procs { asked })
    }

    /// Whether the pod is to end: its Job was deleted, or its time is over.
    pub fn asked_to_end(&self) -> bool {
        self.asked.load(Ordering::Relaxed)
    }

    /// Takes the ends of all that has ended, and says that of `child`, if it was among them.
    pub fn reap(&self, child: u32) -> Option<ExitStatus> {
        let mut end = None;
        while let Ok(status) = waitpid(None, Some(WaitPidFlag::WNOHANG)) {
            let (pid, raw) = match status {
                WaitStatus::Exited(pid, code) => (pid, (code & 0xff) << 8),
                WaitStatus::Signaled(pid, signal, _) => (pid, signal as i32),
                WaitStatus::StillAlive => break,
                _ => continue,
            };
            if pid.as_raw() as u32 == child {
                end = Some(ExitStatus::from_raw(raw));
            }
        }
        end
    }

    /// Ends all of them: asked first if there is a `grace`, and then killed, and with them
    /// every other process of the pod.
    pub fn end(&self, grace: Duration) {
        let until = Instant::now() + grace;
        // Only as the pod's first process: anywhere else these are the whole machine's.
        let mut all = std::process::id() == 1;
        if !grace.is_zero() {
            signal(Signal::SIGTERM);
        }
        loop {
            self.reap(0);
            if all && (Instant::now() >= until || descendants().is_empty()) {
                // At once, so that none gets away by being quicker than one after the other.
                let _ = kill(Pid::from_raw(-1), Signal::SIGKILL);
                all = false;
            }
            let left = match Instant::now() >= until {
                true => signal(Signal::SIGKILL),
                false => descendants().len(),
            };
            if left == 0 {
                return;
            }
            sleep(LOOK);
        }
    }
}

fn signal(signal: Signal) -> usize {
    let all = descendants();
    for pid in &all {
        // One that has ended since is no error.
        let _ = kill(Pid::from_raw(*pid), signal);
    }
    all.len()
}

/// Every process that comes from this one.
fn descendants() -> Vec<i32> {
    let me = std::process::id() as i32;
    let parents: HashMap<i32, i32> = fs::read_dir("/proc")
        .into_iter()
        .flatten()
        .filter_map(|e| {
            let pid = e.ok()?.file_name().to_str()?.parse().ok()?;
            let stat = fs::read(format!("/proc/{pid}/stat")).ok()?;
            Some((pid, parent(&String::from_utf8_lossy(&stat))?))
        })
        .collect();
    let mine = |pid: &i32| {
        let mut at = *pid;
        // As many steps as there are processes, for a pid that was given anew while this was read.
        parents.keys().any(|_| {
            at = parents.get(&at).copied().unwrap_or(0);
            at == me
        })
    };
    parents.keys().copied().filter(mine).collect()
}

/// The bytes on this directory's disk in files that have no name left, but that a process still has
/// open, this one too: the log, if the job has removed it. As far as they can be seen: one that is held by a
/// mapping alone isn't, nor one of a process that closed itself to others.
pub fn nameless(dir: &Path) -> u64 {
    let Ok(disk) = fs::metadata(dir).map(|m| m.dev()) else {
        return 0;
    };
    let mut seen = HashSet::new();
    let mut pids = descendants();
    pids.push(std::process::id() as i32);
    let open = pids
        .iter()
        .filter_map(|pid| fs::read_dir(format!("/proc/{pid}/fd")).ok());
    open.flatten()
        .flatten()
        // What it leads to.
        .filter_map(|e| fs::metadata(e.path()).ok())
        .filter(|m| m.is_file() && m.nlink() == 0 && m.dev() == disk)
        .filter(|m| seen.insert(m.ino()))
        .map(|m| m.blocks() * 512)
        .sum()
}

/// By the line of /proc/PID/stat, whose name, in brackets, can have anything in it.
fn parent(stat: &str) -> Option<i32> {
    let (_, rest) = stat.rsplit_once(") ")?;
    rest.split(' ').nth(1)?.parse().ok()
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_name_can_have_anything_in_it() {
        assert_eq!(super::parent("7 (a) S 9 (b) S 3 7 7 0"), Some(3));
        assert_eq!(super::parent("7"), None);
    }
}
