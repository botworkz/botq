use std::cell::Cell;

use super::*;
use crate::{
    disk::tests::disk,
    place::Dir,
    secrets::tests::{deck_tar, plain, saved, tar},
};

const C: [&str; 6] = [
    "0000000aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "1111111aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "2222222aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "3333333aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "4444444aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "5555555aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
];
const DAY: u64 = 24 * 3600;

fn of(commit: &str) -> Image {
    Image {
        repo: "r".into(),
        name: "deck".into(),
        commit: commit.into(),
    }
}

fn said(i: &Image, at: u64, result: &str) -> Made {
    Made {
        repo: i.repo.clone(),
        name: i.name.clone(),
        commit: i.commit.clone(),
        result: result.into(),
        steps: vec![Step {
            step: "build".into(),
            id: 7,
            job: "deck".into(),
            passed: result == PASS,
            state: State::Succeeded,
            exit_code: Some(0),
            image: None,
            uses: vec![],
        }],
        asked_at: at,
        ended_at: at,
    }
}

/// Publishes an image, from start to finish.
pub fn made(shop: &Shop, i: &Image, at: u64, result: &str) {
    shop.begin(i, at).unwrap();
    let bytes = disk(&i.commit);
    let file = || Ok(&bytes[..]);
    shop.file(i, Is::Disk, "deck.img", file).unwrap().unwrap();
    shop.log(i, "build", &mut &b"built\n"[..]).unwrap();
    shop.end(i, &said(i, at, result)).unwrap();
}

fn names(d: &Dir, i: &Image) -> Vec<String> {
    let dir = dir(i);
    let all = d.list(&dir).unwrap();
    all.iter().map(|n| n[dir.len()..].to_string()).collect()
}

fn place() -> (tempfile::TempDir, Dir) {
    let at = tempfile::tempdir().unwrap();
    let d = Dir::new(at.path()).unwrap();
    (at, d)
}

#[test]
fn image_is_published_completely_or_not_at_all() {
    let (_at, d) = place();
    let (shop, i) = (Shop(&d), of(C[0]));
    assert_eq!(shop.begin(&i, 5).unwrap(), 5);
    // The program stopped here, and is started again.
    assert_eq!(shop.begin(&i, 9).unwrap(), 5);
    assert!(!shop.whole(&i).unwrap());
    // Without a file there is nothing to publish.
    assert!(shop.end(&i, &said(&i, 5, PASS)).is_err());
    made(&shop, &i, 5, PASS);
    assert!(shop.whole(&i).unwrap());
    assert_eq!(shop.made(&i).unwrap().unwrap(), said(&i, 5, PASS));
    assert!(shop.begin(&i, 9).is_err());
    let all = [
        "SHA256SUMS",
        "asked",
        "build.log",
        "commit",
        "deck.img",
        "made.json",
        "result",
    ];
    assert_eq!(names(&d, &i), all);
    // Checked in the same way as by a program that downloads the image.
    let read = |file| shop.read(&i, file).unwrap().unwrap();
    assert_eq!(read(RESULT), "pass\n");
    assert_eq!(read(COMMIT), format!("{}\n", C[0]));
    let sum = crate::place::hex(<sha2::Sha256 as sha2::Digest>::digest(disk(C[0])));
    assert_eq!(read(SUMS), format!("{sum}  deck.img\n"));
}

#[test]
fn handles_force_push() {
    let (_at, d) = place();
    let shop = Shop(&d);
    for (n, c) in C.iter().enumerate() {
        made(&shop, &of(c), n as u64, PASS);
    }
    // Only the oldest of them is on main. It comes first, then the others, starting with the one that was requested
    // last.
    let main = [C[0].to_string()];
    let gone = shop.prune("r", "deck", &main, DAY, |_| Ok(false)).unwrap();
    assert_eq!(gone, [of(C[3]), of(C[2]), of(C[1])]);
}

#[test]
fn old_records_are_deleted() {
    let (_at, d) = place();
    let shop = Shop(&d);
    let all: Vec<String> = (0..RECORDS + 2).map(|n| format!("{n:040}")).collect();
    for (n, c) in all.iter().enumerate() {
        // One without its file, one that failed, and one that is complete, each beyond the limit.
        let text = |file: &str, text: &str| {
            let name = format!("{}{file}", dir(&of(c)));
            d.put(&name, &mut text.as_bytes()).unwrap();
        };
        text(ASKED, "1");
        text(RESULT, if n == RECORDS { "fail: no" } else { PASS });
        if n != RECORDS && n > 2 {
            text(PRUNED, "x");
        }
    }
    made(&shop, &of(C[5]), 1, PASS);
    let main: Vec<String> = all.iter().cloned().chain([C[5].to_string()]).collect();
    shop.prune("r", "deck", &main, DAY, |_| Ok(true)).unwrap();
    let left = shop.ended("r", "deck").unwrap();
    assert_eq!(left.len(), RECORDS + 1);
    assert!(shop.whole(&of(C[5])).unwrap());
    assert!(left.contains(&all[RECORDS - 1]) && !left.contains(&all[RECORDS]));
}

#[test]
fn does_not_overwrite_published_image() {
    let (_at, d) = place();
    let (shop, i) = (Shop(&d), of(C[0]));
    // This instance is still building the image when another one, which found the same jobs, publishes it.
    shop.begin(&i, 5).unwrap();
    made(&shop, &i, 5, PASS);
    let there = names(&d, &i);
    let bytes = disk("another");
    assert!(shop
        .file(&i, Is::Disk, "deck.img", || Ok(&bytes[..]))
        .is_err());
    assert!(shop.end(&i, &said(&i, 5, "fail: no file")).is_err());
    assert!(shop.whole(&i).unwrap());
    assert_eq!(names(&d, &i), there);
}

#[test]
fn failed_image_has_no_file_and_can_be_rebuilt() {
    let (_at, d) = place();
    let (shop, i) = (Shop(&d), of(C[0]));
    made(&shop, &i, 5, "fail: the test deck-test");
    assert!(!shop.whole(&i).unwrap());
    assert!(!names(&d, &i).contains(&"deck.img".into()));
    assert!(names(&d, &i).contains(&"build.log".into()));
    assert_eq!(shop.begin(&i, 9).unwrap(), 9);
    assert_eq!(names(&d, &i), ["asked"]);
}

#[test]
fn container_is_checked_before_publishing() {
    let (_at, d) = place();
    let (shop, i) = (Shop(&d), of(C[0]));
    shop.begin(&i, 1).unwrap();
    let good = deck_tar();
    let put = |tar: &[u8]| {
        let all = shop.file(&i, Is::Container, "deck.tar", || Ok(tar));
        all.unwrap()
    };
    put(&good).unwrap();
    let id = saved(&plain()).1;
    assert_eq!(shop.read(&i, IMAGE_ID).unwrap().unwrap(), format!("{id}\n"));

    let i = of(C[1]);
    let mut bad = plain();
    bad["config"]["Env"] = serde_json::json!(["GH_TOKEN=hunter2"]);
    let bad = tar(&saved(&bad).0);
    let file = |tar: &[u8]| shop.file(&i, Is::Container, "deck.tar", || Ok(tar));
    let why = file(&bad).unwrap().unwrap_err();
    assert!(why.starts_with("its config contains a possible credential"));
    assert!(names(&d, &i).is_empty());

    // The second read returns a different file.
    let times = Cell::new(0);
    let changes = || {
        times.set(times.get() + 1);
        Ok(if times.get() == 1 {
            &good[..]
        } else {
            &bad[..]
        })
    };
    let why = shop.file(&i, Is::Container, "deck.tar", changes);
    assert!(why.unwrap().unwrap_err().contains("changed between"));
    assert!(!names(&d, &i).contains(&"deck.tar".into()));
}

#[test]
fn reserved_file_names_are_refused() {
    let (_at, d) = place();
    for name in ["result", "asked", "made.json", "x.log"] {
        let put = Shop(&d).file(&of(C[0]), Is::Disk, name, || Ok(io::Cursor::new(disk(""))));
        assert!(put.unwrap().is_err(), "{name}");
    }
}

#[test]
fn only_a_disk_is_accepted_as_a_disk() {
    let (_at, d) = place();
    let (shop, i) = (Shop(&d), of(C[0]));
    let put = |bytes: &[u8]| shop.file(&i, Is::Disk, "deck.img", || Ok(bytes)).unwrap();
    // A tar whose first file name begins like a qcow2.
    let mut both = deck_tar();
    both[..8].copy_from_slice(&disk("")[..8]);
    for no in [&deck_tar()[..], &both, b"QFI", b""] {
        assert!(put(no).unwrap_err().contains("isn't a qcow2"));
    }
    assert!(names(&d, &i).is_empty());
    put(&disk("x")).unwrap();
    assert_eq!(shop.read(&i, SUMS).unwrap().unwrap().len(), 64 + 2 + 9);
}

#[test]
fn missing_or_truncated_file_fails_the_image() {
    let (_at, d) = place();
    let (shop, i) = (Shop(&d), of(C[0]));
    let none = || Err::<&[u8], _>(io::Error::from(io::ErrorKind::NotFound));
    for is in [Is::Disk, Is::Container] {
        assert!(shop.file(&i, is, "a.tar", none).unwrap().is_err());
    }
    let cut = &deck_tar()[..3000];
    let got = shop.file(&i, Is::Container, "a.tar", || Ok(cut));
    assert!(got.unwrap().unwrap_err().contains("truncated"));
    // Any other error says nothing about the image.
    let away = || Err::<&[u8], _>(io::Error::other("away"));
    assert!(shop.file(&i, Is::Container, "a.tar", away).is_err());
}

#[test]
fn keeps_newest_and_recently_used_images() {
    let (_at, d) = place();
    let shop = Shop(&d);
    // The newest one fails.
    for (n, c) in C.iter().enumerate() {
        let result = if n == 5 { "fail: no" } else { PASS };
        made(&shop, &of(c), n as u64, result);
    }
    let main: Vec<String> = C.iter().rev().map(|c| c.to_string()).collect();
    let prune = |now, live: &str| {
        let named = |words: &[String]| Ok(words.iter().any(|w| live == w));
        shop.prune("r", "deck", &main, now, named).unwrap()
    };
    // If a main branch can't be read, nothing is deleted.
    let lost = |_: &[String]| Err(io::Error::other("no main"));
    assert!(shop.prune("r", "deck", &main, DAY, lost).is_err());
    assert!(shop.whole(&of(C[0])).unwrap());

    // The oldest image is in use, by the beginning of its commit. Nothing ever referred to the next one.
    assert_eq!(prune(DAY, "0000000"), [of(C[1])]);
    let left = [
        "SHA256SUMS",
        "asked",
        "build.log",
        "commit",
        "made.json",
        "pruned",
        "result",
    ];
    assert_eq!(names(&d, &of(C[1])), left);

    // The store was unreachable when the file should have been deleted.
    d.put(&format!("{}deck.img", dir(&of(C[1]))), &mut &b"x"[..])
        .unwrap();
    assert!(prune(DAY, "0000000").is_empty());
    assert_eq!(names(&d, &of(C[1])), left);

    // An unfinished image of a program that was killed before main moved on.
    let left_over = of("6666666aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    shop.begin(&left_over, 7).unwrap();
    let bytes = disk("x");
    let put = shop.file(&left_over, Is::Disk, "deck.img", || Ok(&bytes[..]));
    put.unwrap().unwrap();
    let mut with = main.clone();
    with.insert(0, left_over.commit.clone());
    let named = |words: &[String]| Ok(words.iter().any(|w| w == "0000000"));
    shop.prune("r", "deck", &with, DAY, named).unwrap();
    assert!(!names(&d, &left_over).is_empty());
    assert!(prune(DAY, "0000000").is_empty());
    assert!(names(&d, &left_over).is_empty());

    // Now another image is in use. The previous one is kept for a rollback, for 30 days after it was last seen.
    assert!(prune(10 * DAY, "0000000").is_empty());
    assert!(prune(11 * DAY, "4444444").is_empty());
    assert!(prune(41 * DAY - 1, "4444444").is_empty());
    assert_eq!(prune(41 * DAY, "4444444"), [of(C[0])]);
    assert!(prune(42 * DAY, "4444444").is_empty());

    // An image whose file was deleted can be built again. It was requested last, so it is kept although it is the
    // oldest.
    made(&shop, &of(C[0]), 50 * DAY, PASS);
    assert!(shop.whole(&of(C[0])).unwrap());
    assert!(prune(90 * DAY, "").is_empty());
}
