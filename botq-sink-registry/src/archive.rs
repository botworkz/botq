//! Reads an image archive as written by docker and BuildKit: an OCI layout in a tar file. The whole archive is read and
//! checked before anything is sent to the registry, because the manifest can be anywhere in it. So an invalid archive
//! leaves nothing behind.

use std::collections::BTreeMap;

use botq_contract::sink::is_sum;
use bytes::Bytes;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::{hex, source::Source, tar, Not};

pub const MANIFEST: &str = "application/vnd.oci.image.manifest.v1+json";
pub const DOCKERS: &str = "application/vnd.docker.distribution.manifest.v2+json";
const CONFIGS: [&str; 2] = [
    "application/vnd.oci.image.config.v1+json",
    "application/vnd.docker.container.image.v1+json",
];
const LAYERS: [&str; 4] = [
    "application/vnd.oci.image.layer.v1.tar",
    "application/vnd.oci.image.layer.v1.tar+gzip",
    "application/vnd.oci.image.layer.v1.tar+zstd",
    "application/vnd.docker.image.rootfs.diff.tar.gzip",
];
/// The maximum size of a manifest, an index and an extended tar header.
pub const TEXT: u64 = 1 << 20;
/// The maximum number of files in an archive.
const FILES: usize = 10_000;

/// The position and size of a file in the archive.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Place {
    pub at: u64,
    pub size: u64,
}

/// The contents of an archive: its index, and the position of each blob by checksum. The checksums have been verified.
#[derive(Debug)]
pub struct Archive {
    index: Bytes,
    parts: BTreeMap<String, Place>,
}

fn refused<T>(why: impl Into<String>) -> Result<T, Not> {
    Err(Not::Refused(why.into()))
}

impl Archive {
    /// Reads an archive with this size and checksum.
    pub async fn read(mut from: Source, size: u64, sum: &str) -> Result<Archive, Not> {
        let (mut index, mut parts) = (None, BTreeMap::new());
        let (mut at, mut more, mut files) = (0u64, tar::More::default(), 0);
        loop {
            let head = from.some(tar::BLOCK).await?;
            at += head.len() as u64;
            let entry = tar::head(&head)
                .map_err(|e| Not::Refused(format!("not an image's archive: {e}")))?;
            let Some(mut entry) = entry else {
                break;
            };
            files += 1;
            if files > FILES {
                return refused(format!("its archive has more than {FILES} files"));
            }
            if entry.kind != tar::Kind::More {
                std::mem::take(&mut more).put_on(&mut entry);
            }
            if entry.size > size - at.min(size) {
                return refused("its archive breaks off");
            }
            let place = Place {
                at,
                size: entry.size,
            };
            let named = entry.name.strip_prefix("blobs/sha256/");
            match (&entry.kind, named) {
                (tar::Kind::More, _) => {
                    let text = all(&mut from, entry.size, "a head in it").await?;
                    more = tar::More::read(&text)
                        .map_err(|e| Not::Refused(format!("not an image's archive: {e}")))?;
                }
                (tar::Kind::File, _) if entry.name == "index.json" => {
                    index = Some(all(&mut from, entry.size, "its index.json").await?);
                }
                (tar::Kind::File, Some(sum)) if is_sum(sum) => {
                    if from.summed(entry.size).await? != sum {
                        return refused(format!(
                            "in its archive blobs/sha256/{sum} is another file"
                        ));
                    }
                    parts.insert(sum.to_string(), place);
                }
                _ => from.pass(entry.size).await?,
            }
            let padding = tar::padding(entry.size) as u64;
            from.pass(padding).await?;
            at += entry.size + padding;
        }
        from.right(sum).await?;
        match index {
            Some(index) => Ok(Archive { index, parts }),
            None => refused("not an image's archive: it has no index.json"),
        }
    }

    /// Returns the only image in the archive: the media type and digest of its manifest, and the manifest's position.
    pub fn one(&self) -> Result<(&'static str, String, Place), Not> {
        #[derive(Deserialize)]
        struct Index {
            manifests: Vec<Part>,
        }
        let index: Index = serde_json::from_slice(&self.index)
            .map_err(|e| Not::Refused(format!("its index.json: {e}")))?;
        let [one] = &index.manifests[..] else {
            return refused("its archive has to have one image");
        };
        let mut kinds = [MANIFEST, DOCKERS].into_iter();
        let Some(kind) = kinds.find(|k| *k == one.media_type) else {
            return refused(
                "its archive has to have one image, for one platform and with no attestations beside it",
            );
        };
        let place = match one.digest.strip_prefix("sha256:") {
            Some(sum) => self.parts.get(sum),
            None => None,
        };
        match place {
            Some(place) if place.size <= TEXT => Ok((kind, one.digest.clone(), *place)),
            Some(_) => refused("its manifest is too large"),
            None => refused("its archive hasn't the image that its index.json names"),
        }
    }

    /// Returns the blobs that the manifest refers to, without duplicates. All of them must be in the archive.
    /// References to other locations or other images are refused.
    pub fn parts(&self, kind: &str, manifest: &[u8]) -> Result<BTreeMap<String, Place>, Not> {
        let m: Manifest = serde_json::from_slice(manifest)
            .map_err(|e| Not::Refused(format!("its manifest: {e}")))?;
        if m.schema_version != 2 || m.media_type != kind {
            return refused("its manifest is of another kind than its index.json says");
        }
        if m.layers.is_empty() {
            return refused("its manifest has no layers");
        }
        let config = [(&m.config, &CONFIGS[..])];
        let layers = m.layers.iter().map(|l| (l, &LAYERS[..]));
        let mut parts = BTreeMap::new();
        for (part, kinds) in config.into_iter().chain(layers) {
            if !kinds.contains(&part.media_type.as_str()) {
                return refused(format!(
                    "its manifest has a part of a kind that isn't taken: {:?}",
                    part.media_type.chars().take(100).collect::<String>()
                ));
            }
            let sum = part.digest.strip_prefix("sha256:").unwrap_or_default();
            match self.parts.get(sum) {
                Some(place) if part.size == Some(place.size) => {
                    parts.insert(sum.to_string(), *place);
                }
                _ => return refused("a part that its manifest names isn't in its archive"),
            }
        }
        Ok(parts)
    }
}

/// Other fields are refused, such as `subject`, which would link the image to another one.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Manifest {
    schema_version: u64,
    /// Required, because the registry refuses docker's manifests without it, and would only do so after it has received
    /// the blobs.
    media_type: String,
    config: Whole,
    layers: Vec<Whole>,
    #[serde(rename = "annotations")]
    _annotations: Option<BTreeMap<String, String>>,
}

/// Other fields are refused: `urls`, from which a node would download the blob, and `data`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Whole {
    media_type: String,
    digest: String,
    size: Option<u64>,
    #[serde(rename = "annotations")]
    _annotations: Option<BTreeMap<String, String>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Part {
    media_type: String,
    digest: String,
}

/// Reads a small file from the archive.
async fn all(from: &mut Source, size: u64, what: &str) -> Result<Bytes, Not> {
    if size > TEXT {
        return refused(format!("{what} is too large"));
    }
    let bytes = from.some(size as usize).await?;
    match bytes.len() as u64 == size {
        true => Ok(bytes),
        false => refused("its archive breaks off"),
    }
}

/// Returns the digest of some bytes.
pub fn digest(bytes: &[u8]) -> String {
    format!("sha256:{}", hex(Sha256::digest(bytes)))
}
