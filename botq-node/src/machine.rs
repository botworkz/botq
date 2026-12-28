//! The commands of the machine, as root on it: what `conf`, `fence` and `join` say, done.
//!
//! It runs code that nobody may have read, so nothing of the cluster's is on it but its kubelet: no
//! network plugin, no kube-proxy. In their place it has a bridge of its own for the jobs, a fence round
//! that, and a runtime with /dev/kvm if it is said to have one. A failure leaves the machine without a kubelet, so no job ever
//! runs outside the fence.

use std::{
    env, fs,
    io::{ErrorKind, Write},
    os::unix::fs::{FileTypeExt, OpenOptionsExt, PermissionsExt},
    path::Path,
    process::{Command, Stdio},
};

use anyhow::{ensure, Context, Result};

use crate::{
    conf::Conf,
    fence,
    join::{self, Token, KVM_SPEC, SOCKET},
};

const DIR: &str = "/etc/botq-node";
const KVM: &str = "/dev/kvm";
const CONTAINERD: &str = "/etc/containerd/config.toml";
const KUBELET: &str = "/etc/kubernetes/kubelet.conf";
/// What kubeadm is given, with the token in it. It is there while a join runs.
const JOIN: &str = "/run/botq-node.join";

fn read(path: impl AsRef<Path>) -> Result<String> {
    let path = path.as_ref();
    fs::read_to_string(path).with_context(|| path.display().to_string())
}

fn write(path: &str, text: &str) -> Result<()> {
    fs::write(path, text).with_context(|| path.to_string())
}

fn said(command: &Command) -> String {
    let words = [command.get_program()]
        .into_iter()
        .chain(command.get_args());
    let words: Vec<_> = words.map(|w| w.to_string_lossy()).collect();
    words.join(" ")
}

fn done(command: &mut Command) -> Result<()> {
    let status = command.status().with_context(|| said(command))?;
    ensure!(status.success(), "{}: {status}", said(command));
    Ok(())
}

fn run(program: &str, args: &[&str]) -> Result<()> {
    done(Command::new(program).args(args))
}

fn output(program: &str, args: &[&str]) -> Result<String> {
    let mut command = Command::new(program);
    let out = command.args(args).stderr(Stdio::inherit()).output();
    let out = out.with_context(|| said(&command))?;
    ensure!(out.status.success(), "{}: {}", said(&command), out.status);
    Ok(String::from_utf8(out.stdout)?)
}

/// `PROGRAM --noflush` with RULES on its stdin: all of them, or none.
fn restore(program: &str, rules: &str) -> Result<()> {
    let mut child = Command::new(program)
        .arg("--noflush")
        .stdin(Stdio::piped())
        .spawn()
        .context(program.to_string())?;
    let mut stdin = child.stdin.take().context("no stdin")?;
    let sent = stdin.write_all(rules.as_bytes());
    drop(stdin);
    let status = child.wait()?;
    ensure!(status.success(), "{program}: {status}");
    sent.with_context(|| program.to_string())
}

fn put_up(c: &Conf) -> Result<()> {
    let device = || fs::metadata(KVM).is_ok_and(|m| m.file_type().is_char_device());
    ensure!(
        !c.kvm || device(),
        "node.conf says that this machine has kvm, and there is no {KVM}"
    );
    fs::create_dir_all("/etc/cni/net.d")?;
    write(
        "/etc/cni/net.d/10-botq.conflist",
        &format!("{:#}\n", fence::bridge(c)),
    )?;

    let ours = "/run/systemd/resolve/resolv.conf";
    let resolv = if Path::new(ours).exists() {
        ours
    } else {
        "/etc/resolv.conf"
    };
    restore(
        "iptables-restore",
        &fence::rules(c, &fence::resolvers(&read(resolv)?)),
    )?;
    restore("ip6tables-restore", &fence::rules6())?;
    for (command, chain, rule) in fence::jumps() {
        let mut check = Command::new(command);
        check.args(["-C", chain]).args(rule).stderr(Stdio::null());
        if !check.status().with_context(|| said(&check))?.success() {
            done(Command::new(command).args(["-I", chain, "1"]).args(rule))?;
        }
    }
    if c.kvm {
        runtime()?;
    }
    Ok(())
}

/// A job's user is one of its own user namespace, so in no group of the machine's: the device is open to
/// all, as few are here.
fn runtime() -> Result<()> {
    write(
        "/etc/udev/rules.d/99-botq-node.rules",
        "KERNEL==\"kvm\", MODE=\"0666\"\n",
    )?;
    fs::set_permissions(KVM, fs::Permissions::from_mode(0o666))?;
    let Some(more) = join::runtime(&read(CONTAINERD)?)? else {
        return Ok(());
    };
    let spec = join::with_kvm(&output("ctr", &["oci", "spec"])?)?;
    write(KVM_SPEC, &format!("{spec:#}\n"))?;
    let mut config = fs::OpenOptions::new().append(true).open(CONTAINERD)?;
    config.write_all(more.as_bytes())?;
    run("systemctl", &["restart", "containerd"])
}

/// The file is gone, or there was none.
fn clear(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Err(why) if why.kind() != ErrorKind::NotFound => {
            Err(why).with_context(|| path.display().to_string())
        }
        _ => Ok(()),
    }
}

/// A file that only root reads, and that goes however its user returns. If systemd ends this program it
/// stays, so its name is always the same one, and each start clears it.
struct Kept<'a>(&'a Path);

impl Kept<'_> {
    fn new<'a>(path: &'a Path, text: &str) -> Result<Kept<'a>> {
        clear(path)?;
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .with_context(|| path.display().to_string())?;
        let kept = Kept(path);
        file.write_all(text.as_bytes())?;
        Ok(kept)
    }
}

impl Drop for Kept<'_> {
    fn drop(&mut self) {
        let _ = clear(self.0);
    }
}

fn join(c: &Conf) -> Result<()> {
    // What it is told is looked at before the token.
    c.name()?;
    c.ca_cert_hash()?;
    let own = Path::new(DIR).join("token");
    let credential = env::var_os("CREDENTIALS_DIRECTORY")
        .map(|d| Path::new(&d).join("botq-node.token"))
        .filter(|p| p.exists());
    let token = match credential {
        Some(path) => read(path)?,
        None if own.exists() => read(&own)?,
        None => String::new(),
    };
    let token = Token::read(&token)?;
    let route = if c.address.is_empty() {
        output(
            "ip",
            &["-4", "-o", "route", "get", &c.api.address.to_string()],
        )?
    } else {
        String::new()
    };
    let text = join::configuration(c, &token, join::address(&c.address, &route)?)?;
    with_file(Path::new(JOIN), &text, |file| {
        // What a join that broke off leaves would stop every later one, with a new token too.
        if Path::new("/etc/kubernetes/pki/ca.crt").exists() {
            run("kubeadm", &["reset", "--force", "--cri-socket", SOCKET])?;
        }
        done(Command::new("kubeadm").args(["join", "--config"]).arg(file))
    })?;
    clear(&own)
}

fn with_file(path: &Path, text: &str, use_it: impl FnOnce(&Path) -> Result<()>) -> Result<()> {
    let kept = Kept::new(path, text)?;
    use_it(kept.0)
}

fn servers_are_shut(c: &Conf) -> Result<()> {
    for host in fence::servers(&read(KUBELET)?)? {
        // By the machine's own rules for names, which are the kubelet's. This program's own might be others.
        let out = Command::new("getent").args(["ahostsv4", host]).output();
        let found = String::from_utf8(out.context("getent")?.stdout)?;
        fence::is_shut(c, host, &found)?;
    }
    Ok(())
}

fn conf() -> Result<Conf> {
    Conf::read(&read(Path::new(DIR).join("node.conf"))?)
}

pub fn fence() -> Result<()> {
    put_up(&conf()?)
}

pub fn up() -> Result<()> {
    clear(Path::new(JOIN))?;
    let c = conf()?;
    put_up(&c)?;
    if !Path::new(KUBELET).exists() {
        join(&c)?;
    }
    // The join has started the kubelet.
    if let Err(why) = servers_are_shut(&c) {
        run("systemctl", &["stop", "kubelet"])?;
        return Err(why);
    }
    run("systemctl", &["start", "kubelet"])
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::bail;

    #[test]
    fn the_file_with_the_token_goes_with_a_join_that_fails() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("join");
        let left = || fs::read_dir(dir.path()).unwrap().count();
        // One that a start left that was killed, and open to all.
        fs::write(&path, "an older token, and longer").unwrap();
        let ended = with_file(&path, "the token", |file| {
            assert_eq!(fs::read_to_string(file)?, "the token");
            assert_eq!(fs::metadata(file)?.permissions().mode() & 0o777, 0o600);
            assert_eq!(left(), 1);
            bail!("no")
        });
        assert_eq!(ended.unwrap_err().to_string(), "no");
        assert_eq!(left(), 0);
        let panics = || with_file(&path, "the token", |_| panic!("on purpose"));
        assert!(std::panic::catch_unwind(panics).is_err());
        assert_eq!(left(), 0);
        fs::write(&path, "an older token").unwrap();
        clear(&path).unwrap();
        assert_eq!(left(), 0);
        clear(&path).unwrap();
        assert!(clear(dir.path()).is_err());
    }

    #[test]
    fn a_command_that_fails_is_named() {
        assert!(run("true", &[]).is_ok());
        assert!(run("false", &["a", "b"])
            .unwrap_err()
            .to_string()
            .starts_with("false a b: "));
        assert!(output("sh", &["-c", "echo x; exit 3"]).is_err());
        assert_eq!(output("echo", &["x"]).unwrap(), "x\n");
        assert!(restore("false", "").is_err());
    }
}
