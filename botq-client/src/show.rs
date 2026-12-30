//! Formats jobs, logs and capacity as short text, without control characters that a terminal would interpret.

use botq_contract::{
    door::{plain, Line},
    protocol::{Capacity, JobInfo, Seen, State},
    sink::{Sending, Sent},
};

/// The maximum number of characters shown per line, unless the full line is requested.
const WIDTH: usize = 300;

pub fn state(s: State) -> &'static str {
    match s {
        State::Queued => "queued",
        State::Running => "running",
        State::Succeeded => "succeeded",
        State::Failed => "failed",
        State::TimedOut => "timed out",
        State::Cancelled => "cancelled",
    }
}

pub fn span(secs: u64) -> String {
    match secs {
        0..=59 => format!("{secs}s"),
        60..=3599 => format!("{}m{:02}s", secs / 60, secs % 60),
        _ => format!("{}h{:02}m", secs / 3600, secs % 3600 / 60),
    }
}

pub fn size(bytes: u64) -> String {
    match bytes {
        0..=1023 => format!("{bytes} B"),
        1024..=1048575 => format!("{} KiB", bytes >> 10),
        1048576..=1073741823 => format!("{} MiB", bytes >> 20),
        _ => gib(bytes),
    }
}

fn cpus(milli: u64) -> String {
    format!("{}.{}", milli / 1000, milli % 1000 / 100)
}

/// The free capacity, in total and per node, as a job must fit on a single node.
pub fn capacity(c: &Capacity) -> String {
    let free = |cpu, of_cpu, memory, of_memory| {
        let (cpu, of_cpu) = (cpus(cpu), cpus(of_cpu));
        let (memory, of_memory) = (gib(memory), gib(of_memory));
        format!("{cpu} of {of_cpu} CPUs and {memory} of {of_memory} free")
    };
    let all = free(
        c.free_cpu_milli,
        c.capacity_cpu_milli,
        c.free_memory,
        c.capacity_memory,
    );
    let mut out = vec![format!("{all}, {} running, {} queued", c.running, c.queued)];
    for n in &c.nodes {
        let has = free(
            n.free_cpu_milli,
            n.capacity_cpu_milli,
            n.free_memory,
            n.capacity_memory,
        );
        let mut line = format!("{}: {has}, {} running", n.name, n.running);
        match (n.jobs, n.others) {
            (_, Some(o)) => line.push_str(&format!(
                ", others there have {} CPUs and {}",
                cpus(o.cpu_milli),
                gib(o.memory)
            )),
            (Some(_), None) => line.push_str(", what others have there isn't known"),
            (None, None) => {}
        }
        out.push(plain(&line));
    }
    out.join("\n")
}

fn gib(bytes: u64) -> String {
    let tenths = (bytes * 10 + (1 << 29)) >> 30;
    format!("{}.{} GiB", tenths / 10, tenths % 10)
}

/// How long the job ran, has been running, or has been queued.
fn since(j: &JobInfo, now: u64) -> String {
    match (j.started_at, j.finished_at) {
        (Some(s), Some(f)) => format!("in {}", span(f.saturating_sub(s))),
        (Some(s), None) => format!("for {}", span(now.saturating_sub(s))),
        (None, Some(_)) => "without a start".into(),
        (None, None) => format!("for {}", span(now.saturating_sub(j.queued_at))),
    }
}

/// A job on one line: `12 test in rust: failed (3) in 34s`.
pub fn job(j: &JobInfo, now: u64) -> String {
    let what = j.name.as_ref().or(j.named.as_ref()).unwrap_or(&j.runs);
    let mut line = format!("{} {} in {}: {}", j.id, cut(what, 60), j.on, state(j.state));
    if let (State::Failed, Some(code)) = (j.state, j.exit_code) {
        line.push_str(&format!(" ({code})"));
    }
    line.push(' ');
    line.push_str(&since(j, now));
    if let Some(w) = &j.waits {
        line.push_str(&format!(", {w}"));
    }
    plain(&line)
}

pub fn other(s: &Seen, now: u64) -> String {
    let what = s.name.as_ref().unwrap_or(&s.issue);
    let mut line = format!("{} {}'s {} in {}: ", s.id, s.owner, cut(what, 60), s.on);
    line.push_str(&format!(
        "{} for {}",
        state(s.state),
        span(now.saturating_sub(s.since))
    ));
    plain(&line)
}

/// The details of a job, as shown by `status`.
pub fn whole(j: &JobInfo, now: u64) -> String {
    let mut out = vec![job(j, now)];
    let mut more = |what: &str, is: String| out.push(plain(&format!("{what:<8}{is}")));
    more("runs", cut(&j.runs, WIDTH));
    if let Some(s) = &j.source {
        more("commit", format!("{} {}", s.repo, s.commit));
    }
    if let Some(r) = &j.ran {
        more("image", r.image.clone());
    }
    if let Some(i) = &j.issue {
        more("issue", i.clone());
    }
    let cpus = cpus(j.cpu_milli);
    let (memory, disk) = (gib(j.memory), gib(j.disk));
    more(
        "has",
        format!(
            "{cpus} CPUs, {memory}, {disk} of disk, {} at most",
            span(j.duration_secs)
        ),
    );
    if let Some(n) = &j.node {
        more("node", n.clone());
    }
    if let Some(s) = &j.sent {
        more("files", sent(s));
    }
    if let Some(n) = &j.note {
        more("note", n.clone());
    }
    out.join("\n")
}

/// Formats the state of sending the output files: `sent to garage: 3`.
pub fn sent(s: &Sent) -> String {
    let (to, n) = (&s.to, s.files);
    let mut line = match s.state {
        Sending::Waits => format!("being sent to {to}, {n} so far"),
        Sending::Done => format!("sent to {to}: {n}"),
        Sending::Failed => format!("not all could be sent to {to}, only {n}"),
    };
    if let Some(why) = &s.note {
        line.push_str(&format!(" ({why})"));
    }
    line
}

fn cut(text: &str, most: usize) -> String {
    match text.char_indices().nth(most) {
        Some((at, _)) => format!("{} ...", &text[..at]),
        None => text.into(),
    }
}

pub fn line(l: &Line, wide: bool) -> String {
    let text = plain(&l.text);
    match wide {
        true => format!("{}: {text}", l.n),
        false => format!("{}: {}", l.n, cut(&text, WIDTH)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn info(more: serde_json::Value) -> JobInfo {
        let mut j = json!({"id": 12, "where": "rust", "runs": "cargo test", "state": "queued", "cpu_milli": 1500,
            "memory": 4u64 << 30, "disk": 512 << 20, "duration_secs": 900, "queued_at": 1000,
            "started_at": null, "finished_at": null, "exit_code": null});
        let more = more.as_object().expect("fields").clone();
        j.as_object_mut().expect("fields").extend(more);
        serde_json::from_value(j).expect("a job")
    }

    #[test]
    fn a_job_in_a_line() {
        let l = |more| job(&info(more), 1100);
        assert_eq!(l(json!({})), "12 cargo test in rust: queued for 1m40s");
        assert_eq!(
            l(json!({"named": "test", "waits": "waits for memory"})),
            "12 test in rust: queued for 1m40s, waits for memory"
        );
        assert_eq!(
            l(json!({"state": "running", "started_at": 1090, "name": "a\u{1b}[31mb\nc"})),
            "12 abc in rust: running for 10s"
        );
        let ended =
            json!({"state": "failed", "started_at": 1010, "finished_at": 1044, "exit_code": 3});
        assert_eq!(l(ended), "12 cargo test in rust: failed (3) in 34s");
        let never = json!({"state": "cancelled", "finished_at": 1044});
        assert_eq!(l(never), "12 cargo test in rust: cancelled without a start");
    }

    #[test]
    fn what_it_has() {
        let said = whole(&info(json!({})), 1000);
        assert!(
            said.ends_with("has     1.5 CPUs, 4.0 GiB, 0.5 GiB of disk, 15m00s at most"),
            "{said}"
        );
        let to = |more: serde_json::Value| {
            let mut s = json!({"to": "garage", "state": "done", "files": 2});
            let more = more.as_object().expect("fields").clone();
            s.as_object_mut().expect("fields").extend(more);
            whole(&info(json!({ "sent": s })), 1000)
        };
        assert!(to(json!({})).ends_with("\nfiles   sent to garage: 2"));
        let some = to(json!({"state": "failed", "note": "a: too large"}));
        assert!(some.ends_with("not all could be sent to garage, only 2 (a: too large)"));
        assert_eq!(span(7260), "2h01m");
        assert_eq!(size(1023), "1023 B");
        assert_eq!(size(5 << 20), "5 MiB");
        assert_eq!(size(3 << 29), "1.5 GiB");
    }

    #[test]
    fn a_long_line_is_cut() {
        let l = Line {
            n: 7,
            text: "é".repeat(400),
        };
        assert_eq!(line(&l, false), format!("7: {} ...", "é".repeat(300)));
        assert_eq!(line(&l, true).chars().count(), 403);
    }
}
