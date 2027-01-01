//! Checks the config and history of a container image for credentials before it is published, and verifies their
//! checksums. Nothing in the image is executed.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Read},
    sync::LazyLock,
};

use regex::Regex;
use serde::{
    de::{DeserializeOwned, DeserializeSeed, Error, MapAccess, SeqAccess, Visitor},
    Deserialize, Deserializer,
};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::{form::is_path, place::hex};

/// What was found in an image.
#[derive(Debug, PartialEq)]
pub struct Looked {
    /// The digest of its manifest.
    pub id: String,
    /// The checksum of its `index.json`, in the form of a digest.
    pub index: String,
    /// Its config and history, as text.
    pub said: String,
}

/// Patterns of credentials, which don't belong in a config or history.
static CREDENTIAL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?i)(token|secret|passw|credential|api[_-]?key|private[_-]?key|BEGIN [A-Z ]*PRIVATE KEY",
        r"|ghp_|github_pat_|glpat-|xox[abp]-|syt_|sk-ant-|AKIA[0-9A-Z]{16})"
    ))
    .expect("a pattern")
});

#[derive(Deserialize)]
struct Saved {
    #[serde(rename = "Config")]
    config: String,
    #[serde(rename = "RepoTags")]
    tags: Vec<String>,
}

#[derive(Deserialize)]
struct Digested {
    digest: String,
}

#[derive(Deserialize)]
struct Index {
    manifests: Vec<Digested>,
}

#[derive(Deserialize)]
struct Manifest {
    config: Digested,
}

/// The `oci-layout` file.
#[derive(Deserialize)]
struct Layout {
    #[serde(rename = "imageLayoutVersion")]
    version: String,
}

/// JSON in which no object has duplicate keys, ignoring case. Docker is written in Go, which accepts `Config` for
/// `config` and uses the last of several duplicates. So Docker could see a different image than the one that is checked
/// here.
struct Strict(Value);

/// Objects in the formats of Docker and OCI whose keys are chosen by the image's author. Go distinguishes the case of
/// these keys.
const THEIRS: [&str; 4] = ["annotations", "exposedports", "labels", "volumes"];

/// Normalizes a key in the same way as Go.
fn fold(name: &str) -> String {
    let one = |c: char| match c {
        '\u{17f}' => 's',
        '\u{212a}' => 'k',
        c => c.to_ascii_lowercase(),
    };
    name.chars().map(one).collect()
}

impl<'de> Deserialize<'de> for Strict {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Any { theirs: false }.deserialize(d).map(Strict)
    }
}

/// Parses any JSON with these rules. `theirs` is set if the keys of the next object are chosen by the image's author.
struct Any {
    theirs: bool,
}

impl<'de> DeserializeSeed<'de> for Any {
    type Value = Value;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Any {
    type Value = Value;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("JSON")
    }
    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut from: A) -> Result<Value, A::Error> {
        let mut all = Vec::new();
        while let Some(v) = from.next_element_seed(Any { theirs: false })? {
            all.push(v);
        }
        Ok(all.into())
    }
    fn visit_map<A: MapAccess<'de>>(self, mut from: A) -> Result<Value, A::Error> {
        let (mut all, mut names) = (Map::new(), BTreeSet::new());
        while let Some(name) = from.next_key::<String>()? {
            let folded = fold(&name);
            let theirs = !self.theirs && THEIRS.contains(&&folded[..]);
            let v = from.next_value_seed(Any { theirs })?;
            let seen = if self.theirs { name.clone() } else { folded };
            if !names.insert(seen) {
                return Err(A::Error::custom("duplicate key"));
            }
            all.insert(name, v);
        }
        Ok(all.into())
    }
}

/// Checks the config and history of an image, and verifies their checksums. Accepts a tar as written by `docker save`,
/// or an OCI archive, which needs no image name. The inner error says why the image is refused, without showing the
/// suspected credential.
pub fn credentials(tar: impl Read) -> io::Result<Result<Looked, String>> {
    Ok(entries(tar)?.and_then(|(held, names)| looked(&held, &names)))
}

fn looked(held: &Held, names: &BTreeSet<String>) -> Result<Looked, String> {
    fn read<T: DeserializeOwned>(held: &Held, file: &str) -> Result<T, String> {
        let bytes = held
            .get(file)
            .ok_or(format!("{file} is missing or too large"))?;
        serde_json::from_slice(bytes)
            .and_then(|Strict(v)| serde_json::from_value(v))
            .map_err(|_| format!("{file} is invalid or has duplicate keys"))
    }
    /// Returns the path of a blob if its contents match its digest.
    fn blob(held: &Held, digest: &str) -> Result<String, String> {
        let sum = digest
            .strip_prefix("sha256:")
            .ok_or("a digest isn't a SHA-256")?;
        let path = format!("blobs/sha256/{sum}");
        match held.get(&path) {
            Some(b) if hex(Sha256::digest(b)) == sum => Ok(path),
            _ => Err("its checksums don't match".into()),
        }
    }
    let index: Index = read(held, "index.json")?;
    let [manifest] = &index.manifests[..] else {
        return Err("it doesn't contain exactly one image".into());
    };
    let id = manifest.digest.clone();
    let at = blob(held, &id)?;
    // A manifest that also contains a list of manifests could be read as an index, which would lead to an image that
    // wasn't checked.
    let whole: Map<String, Value> = read(held, &at)?;
    if whole.keys().any(|k| fold(k) == "manifests") {
        return Err("it doesn't contain exactly one image".into());
    }
    let of: Manifest = read(held, &at)?;
    let config = blob(held, &of.config.digest)?;
    // Docker uses its own `manifest.json` if it exists, containerd uses the index.
    let tag = if names.contains("manifest.json") {
        let saved: Vec<Saved> = read(held, "manifest.json")?;
        let [saved] = &saved[..] else {
            return Err("it doesn't contain exactly one image".into());
        };
        let [tag] = &saved.tags[..] else {
            return Err("it doesn't have exactly one name".into());
        };
        if saved.config != config {
            return Err("its checksums don't match".into());
        }
        tag.clone()
    } else {
        // Docker may load other files in the archive, as in its older formats. Check all names, because the contents of
        // large files aren't kept.
        if let Some(n) = names.iter().find(|n| !of_an_archive(n)) {
            return Err(format!("unexpected file in an OCI archive: {n:?}"));
        }
        let layout: Layout = read(held, "oci-layout")?;
        if layout.version != "1.0.0" {
            return Err("unsupported version of oci-layout".into());
        }
        id.clone()
    };
    // Check the complete config, including unknown fields, with one line for each step of the history.
    let mut says: Map<String, Value> = read(held, &config)?;
    let history = match says.remove("history") {
        Some(Value::Array(steps)) => steps,
        other => other.into_iter().collect(),
    };
    let mut said = Value::from(says).to_string();
    for step in history {
        said.push('\n');
        said += &step.to_string();
    }
    for (n, line) in said.lines().enumerate() {
        if let Some(found) = CREDENTIAL.find(line) {
            let at = if n == 0 { "config" } else { "history" };
            // Only show the beginning, which all credentials of this type have in common.
            let begins: String = found.as_str().chars().take(4).collect();
            return Err(format!(
                "its {at} contains a possible credential that begins with {begins:?}"
            ));
        }
    }
    said += &format!("\n--\nno credentials found in the config or history of {tag}\n");
    let index = held.get("index.json").map(Sha256::digest);
    let index = format!("sha256:{}", index.map(hex).unwrap_or_default());
    Ok(Looked { id, index, said })
}

fn of_an_archive(name: &str) -> bool {
    let digit = |b: u8| matches!(b, b'0'..=b'9' | b'a'..=b'f');
    let blob = name.strip_prefix("blobs/sha256/");
    matches!(name, "oci-layout" | "index.json")
        || blob.is_some_and(|b| b.len() == 64 && b.bytes().all(digit))
}

/// The small files in a tar, by name.
type Held = BTreeMap<String, Vec<u8>>;

const BLOCK: usize = 512;
/// The maximum size of a file that is kept in memory. A config or manifest has a few KiB.
const SMALL: u64 = 1024 * 1024;
/// The maximum total size of these files.
const ALL: usize = 32 * 1024 * 1024;
/// The maximum number of entries in a tar. An image has a few for each layer.
const MOST: usize = 4096;

/// Reads a tar as a stream, without writing it to disk. Anything ambiguous in the tar format is refused, as the program
/// that loads the image could interpret it differently. Returns the small files, and the names of all files.
fn entries(mut tar: impl Read) -> io::Result<Result<(Held, BTreeSet<String>), String>> {
    let mut held = Held::new();
    let mut names = BTreeSet::new();
    let (mut total, mut seen) = (0, 0);
    loop {
        let mut head = [0; BLOCK];
        tar.read_exact(&mut head)?;
        if head.iter().all(|b| *b == 0) {
            break;
        }
        seen += 1;
        if seen > MOST {
            return Ok(Err(format!("it has more than {MOST} entries")));
        }
        let (name, size, kind) = match header(&head) {
            Ok(h) => h,
            Err(why) => return Ok(Err(format!("it isn't a valid tar: {why}"))),
        };
        let mut body = tar.by_ref().take(size.next_multiple_of(BLOCK as u64));
        let mut bytes = Vec::new();
        if size <= SMALL {
            body.read_to_end(&mut bytes)?;
        } else {
            io::copy(&mut body, &mut io::sink())?;
        }
        if body.limit() > 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        bytes.truncate(size as usize);
        match kind {
            b'0' | 0 => {}
            b'5' if size == 0 => continue,
            // Go writes a pax header for a timestamp with a fraction. Other pax headers could change the name or size
            // of the next file. A header that is too large to keep isn't read, so it is refused.
            b'x' if size <= SMALL && times(&bytes) => continue,
            _ => {
                return Ok(Err(format!(
                    "it has an entry of the unsupported type {:?}",
                    kind as char
                )))
            }
        }
        if !is_path(&name) || !names.insert(name.clone()) {
            return Ok(Err(format!("invalid or duplicate file name: {name:?}")));
        }
        if size <= SMALL {
            total += bytes.len();
            if total > ALL {
                return Ok(Err("it has too many small files".into()));
            }
            held.insert(name, bytes);
        }
    }
    // Read everything up to the end. Nothing may follow that another program would still read.
    let mut rest = vec![0; 64 * 1024];
    loop {
        match tar.read(&mut rest)? {
            0 => return Ok(Ok((held, names))),
            n if rest[..n].iter().all(|b| *b == 0) => {}
            _ => return Ok(Err("there is data after its end".into())),
        }
    }
}

/// Whether any program could take this for the beginning of a tar. This includes the oldest format, which can only be
/// recognized by its checksum.
pub fn is_tar(head: &[u8]) -> bool {
    let Some(head) = head.first_chunk::<BLOCK>() else {
        return false;
    };
    let digits = String::from_utf8_lossy(&head[148..156]);
    let digits = digits.trim_matches(['\0', ' ']).split('\0').next();
    let sum = digits.and_then(|d| i64::from_str_radix(d, 8).ok());
    head[257..].starts_with(b"ustar") || sum.is_some_and(|s| sums(head).contains(&s))
}

/// The checksum of a header. Some programs compute it with signed bytes.
fn sums(head: &[u8; BLOCK]) -> [i64; 2] {
    let mut both = [0, 0];
    for (n, b) in head.iter().enumerate() {
        let b = if (148..156).contains(&n) { b' ' } else { *b };
        both[0] += i64::from(b);
        both[1] += i64::from(b as i8);
    }
    both
}

/// The name, size and type of an entry. A size over 8 GiB is encoded differently, and is refused.
fn header(head: &[u8; BLOCK]) -> Result<(String, u64, u8), &'static str> {
    let text = |from: usize, to: usize| {
        let field = &head[from..to];
        let end = field.iter().position(|b| *b == 0).unwrap_or(field.len());
        std::str::from_utf8(&field[..end]).map_err(|_| "a header isn't valid text")
    };
    let number = |from, to| {
        let digits = text(from, to)?.trim_matches(' ');
        u64::from_str_radix(digits, 8).map_err(|_| "a header has an invalid number")
    };
    if i64::try_from(number(148, 156)?) != Ok(sums(head)[0]) {
        return Err("a header has a wrong checksum");
    }
    // The POSIX prefix for long names. In the GNU format, these bytes mean something else.
    let prefix = match &head[257..263] {
        b"ustar\0" => text(345, 500)?,
        _ => "",
    };
    let name = text(0, 100)?;
    let name = match prefix {
        "" => name.to_owned(),
        p => format!("{p}/{name}"),
    };
    Ok((name, number(124, 136)?, head[156]))
}

/// Whether a pax header only contains timestamps.
fn times(records: &[u8]) -> bool {
    let mut rest = records;
    while !rest.is_empty() {
        let len = rest.iter().position(|b| *b == b' ').and_then(|sp| {
            let n: usize = std::str::from_utf8(&rest[..sp]).ok()?.parse().ok()?;
            (n > sp + 1 && n <= rest.len()).then_some((sp + 1, n))
        });
        let Some((from, to)) = len else {
            return false;
        };
        let time = [&b"mtime="[..], b"atime=", b"ctime="];
        if !time.iter().any(|t| rest[from..to].starts_with(t)) {
            return false;
        }
        rest = &rest[to..];
    }
    true
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use serde_json::json;

    fn hash(bytes: &[u8]) -> String {
        hex(Sha256::digest(bytes))
    }

    fn entry_of(kind: u8, name: &str, bytes: &[u8]) -> Vec<u8> {
        let mut head = [0u8; BLOCK];
        head[..name.len()].copy_from_slice(name.as_bytes());
        head[124..135].copy_from_slice(format!("{:011o}", bytes.len()).as_bytes());
        head[156] = kind;
        head[257..263].copy_from_slice(b"ustar\0");
        head[148..156].copy_from_slice(b"        ");
        let sum: u64 = head.iter().map(|b| u64::from(*b)).sum();
        head[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        let mut all = head.to_vec();
        all.extend(bytes);
        all.resize(all.len().next_multiple_of(BLOCK), 0);
        all
    }

    fn tar_of(files: &[(&str, &[u8])]) -> Vec<u8> {
        let mut all: Vec<u8> = files
            .iter()
            .flat_map(|(n, b)| entry_of(b'0', n, b))
            .collect();
        all.extend([0; 2 * BLOCK]);
        all
    }

    /// An image as written by `docker save`, with this config, and its digest.
    pub fn saved(config: &serde_json::Value) -> (Vec<(String, Vec<u8>)>, String) {
        let config = config.to_string().into_bytes();
        let at = format!("blobs/sha256/{}", hash(&config));
        let manifest = json!({"config": {"digest": format!("sha256:{}", hash(&config))}});
        let manifest = manifest.to_string().into_bytes();
        let id = format!("sha256:{}", hash(&manifest));
        let files = vec![
            ("blobs/sha256/layer".to_owned(), vec![7; 2000]),
            (at.clone(), config),
            (format!("blobs/sha256/{}", hash(&manifest)), manifest),
            (
                "index.json".into(),
                json!({"manifests": [{"digest": id}]})
                    .to_string()
                    .into_bytes(),
            ),
            (
                "manifest.json".into(),
                json!([{"Config": at, "RepoTags": ["deck:1"]}])
                    .to_string()
                    .into_bytes(),
            ),
        ];
        (files, id)
    }

    pub fn tar(files: &[(String, Vec<u8>)]) -> Vec<u8> {
        let files: Vec<(&str, &[u8])> = files.iter().map(|(n, b)| (&n[..], &b[..])).collect();
        tar_of(&files)
    }

    pub fn plain() -> serde_json::Value {
        json!({
            "config": {"Env": ["PATH=/bin"], "Labels": {"a": "b"}, "Cmd": ["deck"]},
            "history": [{"created_by": "COPY deck /"}, {"empty_layer": true}],
        })
    }

    /// A valid Docker image.
    pub fn deck_tar() -> Vec<u8> {
        tar(&saved(&plain()).0)
    }

    fn look(tar: &[u8]) -> Result<Looked, String> {
        credentials(tar).expect("a read")
    }

    #[test]
    fn finds_credentials() {
        let (files, id) = saved(&plain());
        let got = look(&tar(&files)).expect("a clean one");
        assert_eq!(got.id, id);
        for says in [
            r#""Env":["PATH=/bin"]"#,
            r#""Cmd":["deck"]"#,
            "\n{\"created_by\":\"COPY deck /\"}\n",
        ] {
            assert!(got.said.contains(says), "{says}");
        }

        let mut with = plain();
        with["config"]["Env"] = json!(["ID=AKIA0123456789ABCDEF"]);
        let why = look(&tar(&saved(&with).0)).expect_err("a key's id");
        assert!(why.ends_with(r#"that begins with "AKIA""#), "{why}");

        for word in [
            "API_KEY=1",
            "apikey",
            "Private-Key",
            "BEGIN OPENSSH PRIVATE KEY",
            "ghp_x",
            "github_pat_x",
            "glpat-x",
            "xoxb-1",
            "syt_x",
            "sk-ant-x",
            "AKIA0123456789ABCDEF",
            "my password",
            "Credential",
        ] {
            for at in [
                "Env",
                "Labels",
                "Entrypoint",
                "Cmd",
                "OnBuild",
                "Healthcheck",
                "ENV",
            ] {
                let mut with = plain();
                with["config"][at] = json!([word]);
                assert!(look(&tar(&saved(&with).0)).is_err(), "{at} {word}");
            }
            for at in ["created_by", "comment"] {
                let mut with = plain();
                with["history"][0][at] = json!(format!("RUN x\n{word}"));
                assert!(look(&tar(&saved(&with).0)).is_err(), "{at} {word}");
            }
            let mut with = plain();
            with["author"] = json!(word);
            assert!(look(&tar(&saved(&with).0)).is_err(), "{word}");
        }
    }

    /// The same image as an OCI archive, which has no image name.
    fn archive(config: &serde_json::Value) -> Vec<(String, Vec<u8>)> {
        let mut files = saved(config).0;
        files[0].0 = format!("blobs/sha256/{}", hash(&files[0].1));
        files[4] = (
            "oci-layout".into(),
            br#"{"imageLayoutVersion":"1.0.0"}"#.to_vec(),
        );
        files
    }

    #[test]
    fn accepts_oci_archive() {
        let docker = look(&deck_tar()).unwrap();
        let good = archive(&plain());
        let got = look(&tar(&good)).expect("a clean one");
        assert_eq!((&got.id, &got.index), (&docker.id, &docker.index));
        assert!(got.said.contains(&got.id));

        let mut with = plain();
        with["config"]["Env"] = json!(["TOKEN=x"]);
        assert!(look(&tar(&archive(&with)))
            .unwrap_err()
            .contains("credential"));

        // The config, manifest, index and layout are each replaced or removed.
        for n in 1..=4 {
            let mut files = good.clone();
            files[n].1 = b"{}".to_vec();
            assert!(look(&tar(&files)).is_err(), "{n}");
            files.remove(n);
            assert!(look(&tar(&files)).is_err(), "without {n}");
        }
        let mut files = good.clone();
        files[4].1 = br#"{"imageLayoutVersion":"2.0.0"}"#.to_vec();
        assert!(look(&tar(&files)).unwrap_err().contains("version"));
        let with = |name: &str, size: usize| {
            let mut files = good.clone();
            files.push((name.into(), vec![b' '; size]));
            look(&tar(&files))
        };
        let large = SMALL as usize + 1;
        assert!(with(&format!("blobs/sha256/{}", "a".repeat(64)), large).is_ok());
        // Files that Docker would read, both small and too large to keep.
        for size in [2, large] {
            assert!(with("manifest.json", size)
                .unwrap_err()
                .contains("manifest.json"));
            for name in [
                "repositories",
                "abc/json",
                "blobs/sha256/abc",
                "blobs/sha512/a",
            ] {
                assert!(
                    with(name, size).unwrap_err().contains("unexpected file"),
                    "{name}"
                );
            }
        }
    }

    #[test]
    fn rejects_multiple_images() {
        let digest = |b: &[u8]| format!("sha256:{}", hash(b));
        let index = |ids: &[&str]| {
            let all: Vec<_> = ids.iter().map(|i| json!({"digest": i})).collect();
            json!({"manifests": all}).to_string().into_bytes()
        };
        for files in [archive(&plain()), saved(&plain()).0] {
            let id = digest(&files[2].1);
            let mut two = files.clone();
            two[3].1 = index(&[&id, &id]);
            assert!(look(&tar(&two)).unwrap_err().contains("exactly one"));
            // A manifest that is also an index.
            for name in ["manifests", "Manifests"] {
                let mut both = files.clone();
                let mut of: Value = serde_json::from_slice(&files[2].1).unwrap();
                of[name] = json!([{"digest": id}]);
                let of = of.to_string().into_bytes();
                both[3].1 = index(&[&digest(&of)]);
                both[2] = (format!("blobs/sha256/{}", hash(&of)), of);
                assert!(
                    look(&tar(&both)).unwrap_err().contains("exactly one"),
                    "{name}"
                );
            }
        }
    }

    #[test]
    fn rejects_duplicate_keys() {
        let read = |text: &str| serde_json::from_str::<Strict>(text);
        let good = r#"{"a": [1, -2, 0.5, null, true, {"b": "c"}], "b": {"a": ""}}"#;
        let same: Value = serde_json::from_str(good).unwrap();
        assert_eq!(read(good).ok().unwrap().0, same);
        let own = r#"{"config": {"Labels": {"version": "1", "Version": "2"}}}"#;
        assert!(read(own).is_ok());
        for no in [
            r#"{"Labels": {"a": "1", "a": "2"}}"#,
            r#"{"Labels": {"labels": {"a": 1, "A": 2}}}"#,
            r#"{"config": {}, "config": {}}"#,
            r#"{"config": {}, "Config": {}}"#,
            r#"[{"x": {"Env": [], "ENV": []}}]"#,
            r#"{"tags": 1, "tag\u017f": 1}"#,
            r#"{"k": 1, "\u212a": 1}"#,
        ] {
            assert!(read(no).is_err(), "{no}");
        }
        // In Docker's manifest.json, where both would be read.
        let mut files = saved(&plain()).0;
        let list = String::from_utf8(files[4].1.clone()).unwrap();
        files[4].1 = list.replace("[{", r#"[{"config": "x", "#).into_bytes();
        assert!(look(&tar(&files)).unwrap_err().contains("duplicate"));
    }

    #[test]
    fn rejects_wrong_checksums() {
        let (good, _) = saved(&plain());
        let with = |n: usize, bytes: &[u8]| {
            let mut files = good.clone();
            files[n].1 = bytes.to_vec();
            tar(&files)
        };
        // The config, manifest, index and Docker's manifest.json are each replaced.
        for n in 1..=4 {
            assert!(look(&with(n, b"{}")).is_err(), "{n}");
            let mut files = good.clone();
            files.remove(n);
            assert!(look(&tar(&files)).is_err(), "without {n}");
        }
        let other = json!([{"Config": "blobs/sha256/layer", "RepoTags": ["deck:1"]}]);
        assert!(look(&with(4, other.to_string().as_bytes())).is_err());
        let at = &good[1].0;
        for tags in [json!([]), json!(["a:1", "b:1"])] {
            let list = json!([{"Config": at, "RepoTags": tags}]).to_string();
            assert!(look(&with(4, list.as_bytes())).is_err());
        }

        // Tars that two programs could read differently.
        let all = tar(&good);
        let body = &all[..all.len() - 2 * BLOCK];
        let after = |more: Vec<u8>| [body, &more[..], &[0; 2 * BLOCK][..]].concat();
        assert!(look(&after(vec![])).is_ok());
        let layer = vec![7; SMALL as usize + 1];
        assert!(look(&after(entry_of(b'0', "layer", &layer))).is_ok());
        assert!(look(&after(entry_of(b'x', "p", b"20 mtime=17000.25\n\n"))).is_err());
        assert!(look(&after(entry_of(b'x', "p", b"18 mtime=17000.25\n"))).is_ok());
        for (kind, name, bytes) in [
            (b'x', "p", &b"22 path=manifest.json\n"[..]),
            (b'L', "././@LongLink", b"manifest.json"),
            (b'2', "manifest", b""),
            (b'0', "manifest.json", b"[]"),
            (b'0', "./manifest.json", b"[]"),
        ] {
            let got = look(&after(entry_of(kind, name, bytes)));
            assert!(got.is_err(), "{name} {}", kind as char);
        }
        assert!(look(&[&all[..], &tar_of(&[("x", b"y")])[..]].concat()).is_err());
        let cut = credentials(&all[..all.len() / 2]);
        assert!(cut.is_err());

        // A header that is too large to keep could contain anything.
        for n in [SMALL as usize, SMALL as usize + 1] {
            let record = format!("{n} mtime=");
            let long = format!("{record}{}\n", "1".repeat(n - record.len() - 1));
            let got = look(&after(entry_of(b'x', "p", long.as_bytes())));
            assert_eq!(got.is_ok(), n as u64 <= SMALL, "{n}");
        }
        let many: Vec<u8> = (0..=MOST)
            .flat_map(|n| entry_of(b'5', &format!("d{n}"), b""))
            .collect();
        assert!(look(&after(many)).unwrap_err().contains("entries"));
    }
}
