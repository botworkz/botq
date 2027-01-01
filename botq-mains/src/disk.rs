//! Checks that a file published as a disk is a complete qcow2 image, and can't be loaded as a container. The contents
//! of the disk aren't inspected.

use crate::secrets::is_tar;

const MAGIC: &[u8] = b"QFI\xfb";
/// The incompatible features that are accepted: the image wasn't closed cleanly, its compression type, and extended L2
/// entries. Not accepted: an image that is marked as corrupt, or that has its data in an external file.
const FINE: u64 = 1 | 8 | 16;

/// Returns why a file with this beginning isn't an acceptable disk. `head` is its first 512 bytes.
pub fn check(head: &[u8]) -> Result<(), &'static str> {
    if head.len() < 512 || !head.starts_with(MAGIC) || is_tar(head) {
        return Err("isn't a qcow2");
    }
    let version = match head[4..8] {
        [0, 0, 0, v @ (2 | 3)] => v,
        _ => return Err("isn't a qcow2 of version 2 or 3"),
    };
    // A program that opens the image would also read that file, from the machine that it runs on.
    let backed = head[8..20].iter().any(|b| *b != 0);
    if backed {
        return Err("is a qcow2 that depends on another file");
    }
    if head[32..36].iter().any(|b| *b != 0) {
        return Err("is an encrypted qcow2");
    }
    let features = head[72..80]
        .iter()
        .fold(0, |all, b| all << 8 | u64::from(*b));
    if version == 3 && features & !FINE != 0 {
        return Err(
            "is a qcow2 that is corrupt, depends on another file, or uses unsupported features",
        );
    }
    Ok(())
}

#[cfg(test)]
pub mod tests {
    use super::*;

    /// The part of a qcow2 header that is checked here.
    pub fn disk(says: &str) -> Vec<u8> {
        let mut all = vec![0; 600];
        all[..8].copy_from_slice(b"QFI\xfb\0\0\0\x03");
        all.extend(says.as_bytes());
        all
    }

    #[test]
    fn accepts_only_complete_disks() {
        let with = |changes: &[(usize, u8)]| {
            let mut all = disk("x");
            changes.iter().for_each(|(at, b)| all[*at] = *b);
            check(&all)
        };
        with(&[]).unwrap();
        with(&[(7, 2)]).unwrap();
        // Version 2 has no feature bits; these bytes mean something else there.
        with(&[(7, 2), (79, 4)]).unwrap();
        with(&[(79, 1 | 8 | 16)]).unwrap();
        for no in [(0, b'q'), (4, 1), (7, 1), (7, 4)] {
            assert!(with(&[no]).unwrap_err().contains("isn't a qcow2"), "{no:?}");
        }
        for no in [(35, 1), (35, 2), (32, 1)] {
            assert!(with(&[no]).unwrap_err().contains("encrypted"), "{no:?}");
        }
        for no in [
            (15, 104),
            (19, 9),
            (79, 2),
            (79, 4),
            (79, 5),
            (79, 32),
            (72, 1),
        ] {
            assert!(with(&[no]).unwrap_err().contains("another file"), "{no:?}");
        }
        assert!(check(&disk("")[..511]).is_err() && check(b"").is_err());
    }

    #[test]
    fn old_tar_is_not_a_disk() {
        // The first file name begins like a qcow2, and there is no `ustar` magic. Go accepts checksums of signed or
        // unsigned bytes.
        for signed in [false, true] {
            let mut all = disk("");
            all[148..156].fill(b' ');
            let sum: i64 = all[..512]
                .iter()
                .map(|b| match signed {
                    true => i64::from(*b as i8),
                    false => i64::from(*b),
                })
                .sum();
            all[148..156].copy_from_slice(format!("\0{sum:06o} ").as_bytes());
            assert!(check(&all).is_err(), "{signed}");
            all[300] = 1;
            check(&all).unwrap();
        }
    }
}
