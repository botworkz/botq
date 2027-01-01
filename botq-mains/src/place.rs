//! The storage interface for published images: files by name.

use std::io::{self, Read};

use sha2::{Digest, Sha256};

/// The maximum size of a small file that is read into memory, such as a list of checksums or a record.
const SMALL: u64 = 1 << 20;

/// An existing file with its size.
pub struct File {
    pub size: u64,
    pub from: Box<dyn Read + Send>,
}

pub trait Place: Sync {
    /// Writes a file atomically: if the reader fails, the previous file is unchanged.
    fn put(&self, name: &str, from: &mut dyn Read) -> io::Result<()>;
    fn get(&self, name: &str) -> io::Result<Option<File>>;
    /// The names with this prefix, sorted.
    fn list(&self, prefix: &str) -> io::Result<Vec<String>>;
    /// Succeeds if the file doesn't exist.
    fn remove(&self, name: &str) -> io::Result<()>;

    /// Reads a small file as text.
    fn text(&self, name: &str) -> io::Result<Option<String>> {
        let Some(file) = self.get(name)? else {
            return Ok(None);
        };
        let mut text = String::new();
        file.from.take(SMALL + 1).read_to_string(&mut text)?;
        match text.len() as u64 > SMALL {
            true => Err(io::Error::other(format!("{name} is too large to read"))),
            false => Ok(Some(text)),
        }
    }
}

pub fn hex(bytes: impl AsRef<[u8]>) -> String {
    bytes.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

/// Computes the checksum of everything that is read through it.
pub struct Summing<R>(R, Sha256);

impl<R: Read> Summing<R> {
    pub fn new(from: R) -> Self {
        Summing(from, Sha256::new())
    }

    pub fn sum(self) -> String {
        hex(self.1.finalize())
    }
}

impl<R: Read> Read for Summing<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.0.read(buf)?;
        self.1.update(&buf[..n]);
        Ok(n)
    }
}

#[cfg(test)]
pub use dir::Dir;
#[cfg(test)]
#[path = "place_dir.rs"]
mod dir;

#[cfg(test)]
mod tests {
    use super::*;

    struct Breaks;
    impl Read for Breaks {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("broken"))
        }
    }

    #[test]
    fn writes_are_atomic() {
        let at = tempfile::tempdir().unwrap();
        let d = Dir::new(at.path()).unwrap();
        assert!(d.put("a/b/c", &mut Breaks).is_err());
        assert_eq!(d.text("a/b/c").unwrap(), None);
        d.put("a/b/c", &mut &b"one"[..]).unwrap();
        assert!(d.put("a/b/c", &mut (&b"tw"[..]).chain(Breaks)).is_err());
        assert_eq!(d.text("a/b/c").unwrap().unwrap(), "one");
        d.put("a/bc", &mut &b"x"[..]).unwrap();
        assert_eq!(d.list("a/b/").unwrap(), ["a/b/c"]);
        assert_eq!(d.list("a/b").unwrap(), ["a/b/c", "a/bc"]);
        assert!(d.list("none/").unwrap().is_empty());
        d.remove("a/b/c").unwrap();
        d.remove("a/b/c").unwrap();
        assert!(d.put("../x", &mut &b"x"[..]).is_err());
    }
}
