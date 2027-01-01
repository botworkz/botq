//! A storage implementation for tests.

use std::{
    fs, io,
    io::Read,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};

use super::{File, Place};

/// Stores the files in a directory.
pub struct Dir(PathBuf);

impl Dir {
    pub fn new(at: &Path) -> io::Result<Dir> {
        fs::create_dir_all(at.join("new"))?;
        fs::create_dir_all(at.join("there"))?;
        Ok(Dir(at.into()))
    }

    fn at(&self, name: &str) -> io::Result<PathBuf> {
        match crate::form::is_path(name) {
            true => Ok(self.0.join("there").join(name)),
            false => Err(io::Error::other(format!("invalid file name: {name:?}"))),
        }
    }
}

fn gone<T>(r: io::Result<T>) -> io::Result<Option<T>> {
    match r {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        r => r.map(Some),
    }
}

impl Place for Dir {
    fn put(&self, name: &str, from: &mut dyn Read) -> io::Result<()> {
        let to = self.at(name)?;
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let new = self
            .0
            .join("new")
            .join(NEXT.fetch_add(1, Relaxed).to_string());
        let mut file = fs::File::create(&new)?;
        io::copy(from, &mut file)?;
        file.sync_all()?;
        fs::create_dir_all(to.parent().unwrap_or(&self.0))?;
        fs::rename(new, to)
    }

    fn get(&self, name: &str) -> io::Result<Option<File>> {
        let Some(file) = gone(fs::File::open(self.at(name)?))? else {
            return Ok(None);
        };
        Ok(Some(File {
            size: file.metadata()?.len(),
            from: Box::new(file),
        }))
    }

    fn list(&self, prefix: &str) -> io::Result<Vec<String>> {
        let top = self.0.join("there");
        // Start at the last complete directory in the prefix.
        let dir = prefix.rsplit_once('/').map_or("", |(dir, _)| dir);
        let (mut all, mut open) = (Vec::new(), vec![top.join(dir)]);
        while let Some(at) = open.pop() {
            for e in gone(fs::read_dir(at))?.into_iter().flatten() {
                let e = e?;
                if e.file_type()?.is_dir() {
                    open.push(e.path());
                    continue;
                }
                let path = e.path();
                let name = path.strip_prefix(&top).ok().and_then(Path::to_str);
                let name = name.ok_or_else(|| io::Error::other("a name that isn't text"))?;
                if name.starts_with(prefix) {
                    all.push(name.to_string());
                }
            }
        }
        all.sort();
        Ok(all)
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        gone(fs::remove_file(self.at(name)?)).map(drop)
    }
}
