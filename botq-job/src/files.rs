//! What goes into the job and what comes out of it. All under the work directory, which is the
//! job's own to write too: so what is taken out is looked at as anybody's.

use std::{
    fs::{self, File, Metadata, Permissions},
    io::{self, BufRead, Seek, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use nix::fcntl::OFlag;

use botq_contract::{
    parcel::{self, Next},
    pod,
    store::{is_made, is_path},
};

use crate::procs;

/// The API has all that it wants, and the pod may end.
pub const LEFT: &str = "/work/.botq/left";

/// The commit's files as they came, for `job` to unpack.
pub const TREE_TAR: &str = "/work/.botq/in/tree.tar";

/// One of `pod`'s paths, in this work directory.
pub fn at(work: &Path, path: &str) -> PathBuf {
    let under = path.strip_prefix(pod::WORK).expect("it is in WORK");
    work.join(under.trim_start_matches('/'))
}

/// Takes the job's files, and puts all of them in place at once: that starts it. False if it has
/// them already.
pub fn put(work: &Path, from: impl BufRead) -> io::Result<bool> {
    let into = at(work, pod::IN);
    if into.exists() {
        return Ok(false);
    }
    // A name of its own, so that two at once don't mix.
    let new = at(work, pod::OWN).join(format!("in.{}", std::process::id()));
    fs::create_dir_all(&new)?;
    let put = parcel::unpack(from, |path, _, bytes| {
        let to = new.join(path);
        fs::create_dir_all(to.parent().expect("it is in new"))?;
        io::copy(bytes, &mut File::create_new(&to)?)?;
        if path.starts_with("uses/") {
            fs::set_permissions(&to, Permissions::from_mode(0o755))?;
        }
        Ok(())
    })
    .and_then(|()| match new.join("job.json").exists() {
        true => fs::rename(&new, &into),
        false => Err(io::Error::other("there is no job.json in it")),
    });
    if put.is_err() {
        fs::remove_dir_all(&new)?;
    }
    match put {
        // Another was first: a directory isn't put over one with files.
        Err(_) if into.exists() => Ok(false),
        put => put.map(|()| true),
    }
}

/// To read, if it is a regular file: a job could have put a link there, or a pipe, whose opening
/// has no end.
pub fn open(file: &Path) -> io::Result<File> {
    let flags = OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK;
    let file = File::options()
        .read(true)
        .custom_flags(flags.bits())
        .open(file)?;
    match file.metadata()?.is_file() {
        true => Ok(file),
        false => Err(io::Error::other(
            "the job has put something else in a file's place",
        )),
    }
}

/// The regular files under a directory, by their paths in it, and how many other things there
/// were. No link is followed.
fn regular(dir: &Path) -> io::Result<(Vec<String>, usize)> {
    let (mut found, mut others) = (Vec::new(), 0);
    let mut dirs = vec![String::new()];
    while let Some(under) = dirs.pop() {
        let here = dir.join(&under);
        // One that the job closed to itself.
        let _ = fs::set_permissions(&here, Permissions::from_mode(0o755));
        for entry in fs::read_dir(here)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            let name = entry.file_name().into_string();
            match name.map(|n| format!("{under}{n}")) {
                Ok(path) if is_path(&path) && kind.is_dir() => dirs.push(path + "/"),
                Ok(path) if is_made(&path) && kind.is_file() => found.push(path),
                _ => others += 1,
            }
        }
    }
    found.sort();
    Ok((found, others))
}

/// What is written in there, in bytes, as far as it can be read while a job goes on writing.
pub fn on_disk(dir: &Path) -> u64 {
    let entries = fs::read_dir(dir).into_iter().flatten().flatten();
    entries
        .filter_map(|e| Some((e.path(), e.metadata().ok()?)))
        .map(|(path, m)| {
            // A file with several names counts once.
            let own = m.blocks() * 512 / m.nlink().max(1);
            match m.is_dir() {
                true => m.blocks() * 512 + on_disk(&path),
                false => own,
            }
        })
        .sum()
}

/// How many things in OUT aren't kept, as they are no files or have no name that can be told; or why nothing is.
pub fn unkept(work: &Path) -> io::Result<usize> {
    let out = at(work, pod::OUT);
    match out.symlink_metadata() {
        Ok(m) if m.is_dir() => regular(&out).map(|(_, others)| others),
        Ok(_) => Err(io::Error::other(
            "the job has put something else in the place of its directory",
        )),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            Err(io::Error::other("the job has removed its directory"))
        }
        Err(e) => Err(e),
    }
}

/// Takes away whatever a job has put there. Out of the way first, and only then removed, as well as that goes:
/// a job can nest directories so deep, or close them so, that some of it stays, and it goes with the pod.
fn clear(work: &Path, path: &Path) -> io::Result<()> {
    let is_dir = match path.symlink_metadata() {
        Ok(m) => m.is_dir(),
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    if !is_dir {
        return fs::remove_file(path);
    }
    // One that is closed can't be moved to another directory.
    fs::set_permissions(path, Permissions::from_mode(0o700))?;
    let away = (0..)
        .map(|n| work.join(format!("away.{n}")))
        .find(|p| p.symlink_metadata().is_err())
        .expect("a name that isn't there");
    fs::rename(path, &away)?;
    let mut dirs = vec![away.clone()];
    while let Some(dir) = dirs.pop() {
        let _ = fs::set_permissions(&dir, Permissions::from_mode(0o700));
        for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
            if entry.file_type().is_ok_and(|t| t.is_dir()) {
                dirs.push(entry.path());
            }
        }
    }
    let _ = fs::remove_dir_all(away);
    Ok(())
}

/// OWN as the program needs it, whatever the job has done to it, with the log in it: `log` is that
/// one, still open. Only once nothing of the job's runs.
pub fn own(work: &Path, log: &mut File) -> io::Result<()> {
    let (own, path) = (at(work, pod::OWN), at(work, pod::LOG));
    if !own.symlink_metadata().is_ok_and(|m| m.is_dir()) {
        clear(work, &own)?;
        fs::create_dir(&own)?;
    }
    fs::set_permissions(&own, Permissions::from_mode(0o755))?;
    let id = |m: Metadata| (m.dev(), m.ino());
    if path.symlink_metadata().map(id).ok() != Some(id(log.metadata()?)) {
        clear(work, &path)?;
        let mut new = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        log.rewind()?;
        io::copy(log, &mut new)?;
        *log = new;
    }
    Ok(())
}

/// Writes the end, whole or not at all, and says it. Only once nothing of the job's runs.
pub fn end(work: &Path, end: &[u8]) -> io::Result<()> {
    let (new, to) = (at(work, pod::OWN).join("end.new"), at(work, pod::END));
    // What the job put there: a pipe, whose opening has no end, or its own word for how it ended.
    for path in [&new, &to, &at(work, LEFT)] {
        clear(work, path)?;
    }
    File::create_new(&new)?.write_all(end)?;
    fs::rename(new, to)?;
    procs::say_ended()
}

/// The log and all that was made, as a parcel. It leaves them where they are.
pub fn take(work: &Path, mut to: impl Write) -> io::Result<()> {
    let mut pack = |name: &str, file: &Path| {
        // One that the job put there itself, and closed.
        let _ = fs::set_permissions(file, Permissions::from_mode(0o644));
        let file = open(file)?;
        parcel::pack(&mut to, name, file.metadata()?.len(), file)
    };
    pack("log", &at(work, pod::LOG))?;
    let out = at(work, pod::OUT);
    if out.symlink_metadata().is_ok_and(|m| m.is_dir()) {
        for path in regular(&out)?.0 {
            pack(&format!("made/{path}"), &out.join(&path))?;
        }
    }
    to.write_all(Next::End.line().as_bytes())?;
    to.flush()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("botq-job-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).expect("a directory");
        d
    }

    fn parcel(files: &[(&str, &str)]) -> Vec<u8> {
        let mut p = Vec::new();
        for (path, text) in files {
            parcel::pack(&mut p, path, text.len() as u64, text.as_bytes()).expect("packed");
        }
        p.extend(Next::End.line().as_bytes());
        p
    }

    #[test]
    fn a_cut_parcel_starts_nothing_and_the_second_is_not_taken() {
        let work = dir("put");
        let whole = parcel(&[("job.json", "{}"), ("uses/a/b", "x")]);
        for cut in 0..whole.len() {
            assert!(put(&work, &whole[..cut]).is_err(), "{cut} bytes");
            assert_eq!(fs::read_dir(at(&work, pod::OWN)).expect("own").count(), 0);
        }
        assert!(put(&work, &parcel(&[("tree.tar", "")])[..]).is_err());
        assert!(put(&work, &whole[..]).expect("put"));
        let mode = fs::metadata(at(&work, pod::IN).join("uses/a/b"))
            .expect("b")
            .mode();
        assert_eq!(mode & 0o777, 0o755);
        assert!(!put(&work, &parcel(&[("job.json", "other")])[..]).expect("no put"));
        assert_eq!(fs::read(at(&work, pod::JOB)).expect("job"), b"{}");
        fs::remove_dir_all(work).expect("removed");
    }

    #[test]
    fn what_a_job_left_is_taken_and_no_link_is_followed() {
        let work = dir("made");
        let out = at(&work, pod::OUT);
        assert!(unkept(&work).is_err(), "it isn't there");
        fs::create_dir_all(out.join("new")).expect("out");
        fs::create_dir_all(at(&work, pod::OWN)).expect("own");
        fs::write(out.join("new/closed"), "n").expect("write");
        fs::set_permissions(out.join("new/closed"), Permissions::from_mode(0o0)).expect("mode");
        fs::set_permissions(out.join("new"), Permissions::from_mode(0o0)).expect("mode");
        fs::write(out.join("v"), "v").expect("write");
        symlink("/etc/passwd", out.join("link")).expect("link");
        symlink("/etc", out.join("etc")).expect("link");
        assert_eq!(unkept(&work).expect("out"), 2);

        let taken = || {
            let (mut parcel, mut got) = (Vec::new(), Vec::new());
            take(&work, &mut parcel).expect("take");
            parcel::unpack(&parcel[..], |path, _, bytes| {
                got.push((path.to_string(), io::read_to_string(bytes)?));
                Ok(())
            })
            .expect("a parcel");
            got
        };
        fs::write(at(&work, pod::LOG), "l\n").expect("log");
        let want = [("log", "l\n"), ("made/new/closed", "n"), ("made/v", "v")];
        let want = want.map(|(p, t)| (p.to_string(), t.to_string()));
        for _ in 0..2 {
            assert_eq!(taken(), want);
        }

        fs::rename(&out, work.join("else")).expect("away");
        symlink("else", &out).expect("link");
        assert!(unkept(&work).is_err(), "it is a link");
        assert_eq!(taken(), want[..1]);

        fs::remove_file(at(&work, pod::LOG)).expect("log");
        nix::unistd::mkfifo(&at(&work, pod::LOG), nix::sys::stat::Mode::S_IRWXU).expect("pipe");
        assert!(
            take(&work, Vec::new()).is_err(),
            "it doesn't wait for a pipe"
        );
        fs::remove_dir_all(work).expect("removed");
    }
}
