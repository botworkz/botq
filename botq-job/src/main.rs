//! The program in a job's pod (../botq-contract/CONTRACT.md). The pod starts it without an
//! argument, to run its one job. The API calls it with a verb, by exec, in the same pod.
#![forbid(unsafe_code)]

mod files;
mod job;
mod procs;

use std::{
    fs::File,
    io::{self, BufRead, BufReader, BufWriter, Write},
    path::Path,
    process::ExitCode,
    thread::sleep,
    time::Duration,
};

use botq_contract::{door::Part, pod};

/// Between two looks for a file that another process of the pod's writes.
const LOOK: Duration = Duration::from_millis(200);

/// The pod that it is in.
struct Here<'a> {
    work: &'a Path,
    /// The process that runs the job.
    first: u32,
    memory: &'a Path,
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    // The tests have no pod, and say where they have its parts. By the arguments, which are the pod's own words, and
    // never by the environment: the jobs' image has a say in that.
    let called = match args[..] {
        ["--in", work, first, memory, ref verb @ ..] => {
            first.parse().map_err(io::Error::other).and_then(|first| {
                call(
                    &Here {
                        work: Path::new(work),
                        first,
                        memory: Path::new(memory),
                    },
                    verb,
                )
            })
        }
        ref verb => call(
            &Here {
                work: Path::new(pod::WORK),
                first: 1,
                memory: Path::new(job::MEMORY),
            },
            verb,
        ),
    };
    match called {
        Ok(code) => ExitCode::from(code),
        Err(e) => {
            eprintln!("botq-job: {e}");
            ExitCode::FAILURE
        }
    }
}

fn call(here: &Here, args: &[&str]) -> io::Result<u8> {
    let work = here.work;
    procs::close_to_others()?;
    if args == ["--help"] {
        println!("botq-job: runs the one job of its pod, which botq-api gives it.");
        return Ok(0);
    }
    procs::is_closed()?;
    match args {
        [] => return job::run(work, here.memory),
        [pod::PUT] => {
            if !files::put(work, BufReader::new(io::stdin().lock()))? {
                return Ok(pod::HAS as u8);
            }
        }
        [pod::LOG_OF, from, lines, search @ ..] if search.len() < 2 => {
            let number = |s: &str| s.parse::<u64>().map_err(io::Error::other);
            let from = Some(number(from)?).filter(|n| *n > 0);
            let search = search.first().map(|s| s.to_string());
            log(
                here,
                Part::new(from, Some(number(lines)? as usize), search),
                BufWriter::new(io::stdout()),
            )?;
        }
        [pod::WAIT] => {
            let end = files::at(work, pod::END);
            while !procs::has_ended(here.first) {
                sleep(LOOK);
            }
            io::copy(&mut files::open(&end)?, &mut io::stdout())?;
        }
        [pod::TAKE] if !procs::has_ended(here.first) => {
            return Err(io::Error::other("the job hasn't ended"))
        }
        [pod::TAKE] => files::take(work, BufWriter::new(io::stdout()))?,
        [pod::LEAVE] => drop(File::create(files::at(work, files::LEFT))?),
        _ => {
            return Err(io::Error::other(
                "the API calls it: put, log FROM LINES [SEARCH], wait, take or leave",
            ))
        }
    }
    Ok(0)
}

fn log(here: &Here, mut part: Part, mut out: impl Write) -> io::Result<()> {
    // Looked at first: a log read after its end has it all.
    let done = procs::has_ended(here.first);
    match files::open(&files::at(here.work, pod::LOG)) {
        Ok(f) => {
            let mut f = BufReader::new(f);
            let mut line = Vec::new();
            while f.read_until(b'\n', &mut line)? > 0 {
                let text = line.strip_suffix(b"\n").unwrap_or(&line);
                part.take(&String::from_utf8_lossy(text));
                line.clear();
            }
        }
        // A job that hasn't got its files yet.
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    serde_json::to_writer(&mut out, &part.answer(done))?;
    writeln!(out)
}
