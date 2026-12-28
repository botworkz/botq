//! How files go into a pod and out of it, by exec: for each a line of JSON with its path and size
//! and then its bytes, and at last a line that says it was all. There is no other kind of thing
//! in it, so a job can't send a link or a device. A parcel without its last line was cut off.

use std::io::{self, BufRead, Read, Write};

use serde::{Deserialize, Serialize};

use crate::store::is_path;

/// The longest line: a path of `is_path` in JSON, which can take six bytes for one.
const LINE: u64 = 8 * 1024;

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Next {
    File { path: String, size: u64 },
    End,
}

impl Next {
    /// By its line, without the line's end. A path that isn't one is an error.
    pub fn read(line: &str) -> Result<Next, String> {
        match serde_json::from_str(line) {
            Ok(Next::File { path, .. }) if !is_path(&path) => Err(format!("no path: {path:?}")),
            Ok(next) => Ok(next),
            Err(e) => Err(format!("no line of a parcel: {e}")),
        }
    }

    pub fn line(&self) -> String {
        let mut line = serde_json::to_string(self).expect("strings and numbers");
        line.push('\n');
        line
    }
}

/// Each file of a parcel, whose bytes `take` reads: what it leaves is passed over.
pub fn unpack(
    mut from: impl BufRead,
    mut take: impl FnMut(&str, u64, &mut dyn Read) -> io::Result<()>,
) -> io::Result<()> {
    loop {
        let mut line = String::new();
        (&mut from).take(LINE).read_line(&mut line)?;
        let Some(line) = line.strip_suffix('\n') else {
            return Err(io::ErrorKind::UnexpectedEof.into());
        };
        match Next::read(line).map_err(io::Error::other)? {
            Next::End => return Ok(()),
            Next::File { path, size } => {
                let mut bytes = (&mut from).take(size);
                take(&path, size, &mut bytes)?;
                io::copy(&mut bytes, &mut io::sink())?;
                if bytes.limit() > 0 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
            }
        }
    }
}

/// One file into a parcel: `size` bytes of it, or an error, after which the parcel is no use.
pub fn pack(mut to: impl Write, path: &str, size: u64, bytes: impl Read) -> io::Result<()> {
    let path = path.to_string();
    to.write_all(Next::File { path, size }.line().as_bytes())?;
    match io::copy(&mut bytes.take(size), &mut to)? {
        n if n == size => Ok(()),
        n => Err(io::Error::other(format!("{n} bytes of {size}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all(parcel: &[u8]) -> io::Result<Vec<(String, String)>> {
        let mut got = Vec::new();
        unpack(parcel, |path, _, bytes| {
            let mut text = String::new();
            bytes.read_to_string(&mut text)?;
            got.push((path.to_string(), text));
            Ok(())
        })?;
        Ok(got)
    }

    #[test]
    fn what_goes_in_comes_out_and_a_cut_one_is_no_parcel() {
        let mut parcel = Vec::new();
        pack(&mut parcel, "log", 6, &b"a\nb\n{}"[..]).expect("log");
        pack(&mut parcel, "made/x y", 0, &b""[..]).expect("empty");
        parcel.extend(Next::End.line().as_bytes());
        let got = all(&parcel).expect("a parcel");
        let want = [("log", "a\nb\n{}"), ("made/x y", "")];
        assert_eq!(got, want.map(|(p, t)| (p.to_string(), t.to_string())));
        for cut in 0..parcel.len() {
            assert!(all(&parcel[..cut]).is_err(), "{cut} bytes");
        }
    }

    #[test]
    fn a_path_stays_inside() {
        for path in ["../x", "/x", "made//x", ""] {
            let mut parcel = Vec::new();
            pack(&mut parcel, path, 0, &b""[..]).expect("pack");
            assert!(all(&parcel).is_err(), "{path:?}");
        }
        assert!(pack(Vec::new(), "x", 3, &b"ab"[..]).is_err());
    }
}
