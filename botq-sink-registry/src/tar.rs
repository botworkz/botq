//! A minimal tar implementation: writes and reads the headers of files.

pub const BLOCK: usize = 512;
/// The maximum length of a name in a plain header.
pub const NAME_MOST: usize = 100;
/// The size of the end-of-archive marker.
const END: usize = 2 * BLOCK;

/// Returns what comes before a file of this size, and what comes after it, including the end of the archive. The file
/// is readable for all users.
pub fn around(name: &str, size: u64) -> (Vec<u8>, Vec<u8>) {
    let mut h = vec![0; BLOCK];
    let mut put = |at: usize, text: &str| h[at..at + text.len()].copy_from_slice(text.as_bytes());
    put(0, name);
    put(100, "0000444\0");
    put(108, "0000000\0");
    put(116, "0000000\0");
    if size < 1 << 33 {
        put(124, &format!("{size:011o}\0"));
    }
    put(136, "00000000000\0");
    put(148, "        ");
    put(156, "0");
    put(257, "ustar\x0000");
    if size >= 1 << 33 {
        // The size doesn't fit into eleven octal digits. Use GNU's binary format.
        h[124] = 0x80;
        h[128..136].copy_from_slice(&size.to_be_bytes());
    }
    let sum = summed(&h);
    h[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
    (h, vec![0; padding(size) + END])
}

pub fn padding(size: u64) -> usize {
    (size.wrapping_neg() % BLOCK as u64) as usize
}

/// The checksum of a header. Its own field counts as spaces.
fn summed(h: &[u8]) -> u64 {
    let of = |(i, b): (usize, &u8)| u64::from(if (148..156).contains(&i) { b' ' } else { *b });
    h.iter().enumerate().map(of).sum()
}

#[derive(Debug, PartialEq)]
pub struct Entry {
    pub name: String,
    pub size: u64,
    pub kind: Kind,
}

#[derive(Debug, PartialEq, Clone, Copy)]
pub enum Kind {
    File,
    /// An extended header for the next entry (`More`).
    More,
    /// A directory, a link or another type.
    Other,
}

/// The values of an extended header, which replace those in the next header. Go's tar writes sizes from 8 GiB on this
/// way.
#[derive(Default, Debug, PartialEq)]
pub struct More {
    name: Option<String>,
    size: Option<u64>,
}

impl More {
    /// Parses lines of the form `LENGTH NAME=VALUE`. The length is that of the whole line.
    pub fn read(mut text: &[u8]) -> Result<More, &'static str> {
        const WRONG: &str = "a head in it can't be read";
        let mut more = More::default();
        while !text.is_empty() {
            let blank = text.iter().position(|b| *b == b' ').ok_or(WRONG)?;
            let long = std::str::from_utf8(&text[..blank]).map_err(|_| WRONG)?;
            let long: usize = long.parse().map_err(|_| WRONG)?;
            let line = text.get(blank + 1..long).ok_or(WRONG)?;
            let line = line.strip_suffix(b"\n").ok_or(WRONG)?;
            let equals = line.iter().position(|b| *b == b'=').ok_or(WRONG)?;
            let value = std::str::from_utf8(&line[equals + 1..]);
            match &line[..equals] {
                b"path" => more.name = Some(value.map_err(|_| WRONG)?.into()),
                b"size" => {
                    let size = value.ok().and_then(|v| v.parse().ok());
                    more.size = Some(size.ok_or(WRONG)?);
                }
                _ => {}
            }
            text = &text[long..];
        }
        Ok(more)
    }

    pub fn put_on(self, entry: &mut Entry) {
        if let Some(name) = self.name {
            entry.name = plain(&name);
        }
        entry.size = self.size.unwrap_or(entry.size);
    }
}

fn plain(name: &str) -> String {
    name.trim_start_matches("./").into()
}

fn number(field: &[u8]) -> Option<u64> {
    if field[0] == 0x80 {
        // The header's checksum field is too short for a binary number.
        let (high, low) = field[1..].split_at(field.len().checked_sub(9)?);
        let low = <[u8; 8]>::try_from(low).ok()?;
        return high
            .iter()
            .all(|b| *b == 0)
            .then(|| u64::from_be_bytes(low));
    }
    let text = std::str::from_utf8(field).ok()?;
    let text = text.trim_matches(|c| c == '\0' || c == ' ');
    match text {
        "" => Some(0),
        digits => u64::from_str_radix(digits, 8).ok(),
    }
}

/// Returns `None` at the end of the archive.
pub fn head(h: &[u8]) -> Result<Option<Entry>, &'static str> {
    if h.len() != BLOCK {
        return Err("it breaks off");
    }
    if h.iter().all(|b| *b == 0) {
        return Ok(None);
    }
    if number(&h[148..156]) != Some(summed(h)) {
        return Err("it is no tar, or a packed one");
    }
    let name = h[..NAME_MOST].split(|b| *b == 0).next().unwrap_or_default();
    let name = std::str::from_utf8(name).map_err(|_| "a name in it is no text")?;
    Ok(Some(Entry {
        name: plain(name),
        size: number(&h[124..136]).ok_or("a size in it is no number")?,
        kind: match h[156] {
            b'0' | 0 => Kind::File,
            b'x' => Kind::More,
            _ => Kind::Other,
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Tests with the system's tar, and with sizes above and below the limit of eleven octal digits.
    #[test]
    fn system_tar_reads_archive() {
        use std::io::{Seek, SeekFrom, Write};
        let at = std::env::temp_dir().join(format!("botq-tar-{}", std::process::id()));
        for size in [5, (1 << 33) - 1, 1 << 33, (1 << 33) + 7] {
            let (h, tail) = around("disk.qcow2", size);
            let mut f = std::fs::File::create(&at).expect("a file");
            f.write_all(&h).expect("its head");
            // A sparse file, which takes no disk space.
            f.seek(SeekFrom::Current(size as i64)).expect("a hole");
            f.write_all(&tail).expect("its end");
            let ls = std::process::Command::new("tar")
                .arg("-tvf")
                .arg(&at)
                .output();
            let ls = ls.expect("tar");
            let text = String::from_utf8_lossy(&ls.stdout).to_string();
            assert!(ls.status.success() && ls.stderr.is_empty(), "{ls:?}");
            assert!(text.starts_with("-r--r--r--"), "{text}");
            assert!(text.contains(&format!(" {size} ")), "{text}");
        }
        std::fs::remove_file(&at).expect("gone");
    }

    #[test]
    fn reads_extended_headers() {
        let more = More::read(b"20 size=10737418240\n12 path=./a\n18 mtime=1.5000000\n");
        assert!(more.is_err(), "a line that isn't as long as it says");
        let more = More::read(b"20 size=10737418240\n12 path=./a\n13 mtime=1.5\n").expect("two");
        let (h, _) = around("b", 0);
        let mut entry = head(&h).expect("a head").expect("a file");
        more.put_on(&mut entry);
        assert_eq!((entry.name.as_str(), entry.size), ("a", 10 << 30));
        for wrong in [
            "5",
            "x size=1\n",
            "8 size=1\n",
            "99 size=1\n",
            "0 size=1\n",
            "9 size=-\n",
            "3 a\n",
        ] {
            assert!(More::read(wrong.as_bytes()).is_err(), "{wrong:?}");
        }
        assert_eq!(More::read(b""), Ok(More::default()));
    }

    #[test]
    fn reads_own_headers() {
        for size in [0, 1, 512, 3 << 30, (1 << 33) - 1, 1 << 33, 1 << 40] {
            let (h, tail) = around("disk.qcow2", size);
            let entry = head(&h).expect("a head").expect("a file");
            assert_eq!(entry.name, "disk.qcow2");
            assert_eq!((entry.size, entry.kind), (size, Kind::File));
            assert_eq!((size + tail.len() as u64) % 512, 0, "{size}");
        }
        assert_eq!(head(&[0; BLOCK]), Ok(None));
        assert!(head(&[0; 7]).is_err());
        let (mut h, _) = around("a", 5);
        h[0] = b'b';
        assert!(head(&h).is_err());
        // Binary numbers in each field that is read, and numbers that are too large.
        for at in [124, 148] {
            let (mut h, _) = around("a", 5);
            h[at] = 0x80;
            assert!(head(&h).is_err(), "{at}");
            h[at..at + 8].fill(0xff);
            assert!(head(&h).is_err(), "{at}");
        }
    }
}
