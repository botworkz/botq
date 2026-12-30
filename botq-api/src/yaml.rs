//! Reads the files that people write: an environment, which is the operator's, and a commit's `botq.yaml`, which is
//! a stranger's.

use serde::de::DeserializeOwned;
use serde_saphyr::{options::DuplicateKeyPolicy, options::MergeKeyPolicy, Budget};

/// One document, with no key twice, and none of the ways in which a part of it can stand for another: anchors,
/// aliases and merges. No tag changes what is written. The error is one line, for the file's author.
pub fn read<T: DeserializeOwned>(text: &[u8], most: usize) -> Result<T, String> {
    if text.len() > most {
        return Err(format!(
            "it has {} bytes, and {most} is the most",
            text.len()
        ));
    }
    let text = std::str::from_utf8(text).map_err(|_| "it isn't UTF-8")?;
    let mut budget = Budget::default();
    budget.max_aliases = 0;
    budget.max_anchors = 0;
    budget.max_depth = 16;
    let options = serde_saphyr::options! {
        budget: Some(budget),
        duplicate_keys: DuplicateKeyPolicy::Error,
        merge_keys: MergeKeyPolicy::Error,
        with_snippet: false,
        // What stands there is what is meant: no tag makes another word of it.
        ignore_binary_tag_for_string: true,
        reject_unsupported_tags: true,
    };
    serde_saphyr::from_str_with_options(text, options).map_err(|e| {
        let e = e.to_string();
        e.chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .take(500)
            .collect()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use botq_contract::{
        environment::Environment,
        job::{Jobs, FILE_MOST},
    };

    fn jobs(text: &str) -> Result<Jobs, String> {
        let j: Jobs = read(text.as_bytes(), FILE_MOST)?;
        j.check().map(|()| j)
    }

    /// This repository's own `botq.yaml`.
    #[test]
    fn own_botq_yaml_is_valid() {
        let j = jobs(include_str!("../../botq.yaml")).expect("a right file");
        assert!(j.jobs.contains_key("test") && j.jobs.contains_key("clippy"));
    }

    /// The examples in the page on the forms are ones.
    #[test]
    fn the_page_is_right() {
        let page = include_str!("../../botq-contract/FORMS.md");
        let blocks: Vec<&str> = page
            .split("```yaml\n")
            .skip(1)
            .filter_map(|b| b.split("```").next())
            .collect();
        let mut environments = Vec::new();
        let mut commits = Vec::new();
        for text in blocks {
            if text.contains("\njobs:") {
                commits.push(jobs(text).expect(text));
            } else {
                let e: Environment = read(text.as_bytes(), FILE_MOST).expect(text);
                e.check().expect(text);
                environments.push(e);
            }
        }
        assert_eq!((environments.len(), commits.len()), (2, 3));
        for job in commits.iter().flat_map(|c| c.jobs.values()) {
            let on = environments.iter().find(|e| e.name == job.on);
            on.expect("its environment")
                .takes(job, true)
                .expect("a job");
        }
    }

    /// A word that looks like something else is still the word that was written.
    #[test]
    fn a_word_is_what_was_written() {
        let j =
            jobs("botq: 1\njobs: {test: {where: rust, run: [no, 010, 1.50, true]}}").expect("jobs");
        assert_eq!(j.jobs["test"].run, ["no", "010", "1.50", "true"]);
        let j = jobs("botq: 1\njobs: {test: {where: rust, run: [!!binary aGk=]}}").expect("jobs");
        assert_eq!(j.jobs["test"].run, ["aGk="]);
        // Where a form leaves the kind open, a plain word may be a number or yes, and one in quotes is a text.
        let text = "botq: 1\njobs: {test: {where: image, ask: {way: w, fields: {f: [0x10, 0X10, \"1\", no]}}}}";
        let j = jobs(text).expect("jobs");
        let ask = j.jobs["test"].ask.as_ref().expect("ask");
        assert_eq!(ask.fields["f"], serde_json::json!([16, 16, "1", false]));
        // This one is no word at all.
        assert!(jobs("botq: 1\njobs: {test: {where: rust, run: [a, ~]}}").is_err());
    }

    #[test]
    fn what_could_be_read_in_two_ways_is_refused() {
        let good = "botq: 1\njobs:\n  test: {where: rust, run: [cargo, test]}\n";
        assert_eq!(jobs(good).expect("jobs").jobs.len(), 1);
        for (text, says) in [
            (
                format!("{good}  test: {{where: rust, run: [\"true\"]}}\n"),
                "duplicate",
            ),
            (
                good.replace("where: rust", "where: rust, where: vm"),
                "duplicate",
            ),
            (good.replace("[cargo, test]", "&a [cargo, test]"), "anchor"),
            (format!("{good}  b: *a\n"), "a"),
            (format!("{good}---\n{good}"), "document"),
            (
                good.replace("{where: rust,", "{<<: {where: rust},"),
                "merge",
            ),
            (good.replace("[cargo, test]", &"[".repeat(40)), ""),
            (good.replace("rust", "rust, colour: red"), "colour"),
            (
                good.replace("[cargo, test]", "!include /etc/hostname"),
                "include",
            ),
            (good.replace("[cargo, test]", "[!mine cargo]"), "tag"),
            (good.replace("[cargo, test]", "[!str cargo]"), "tag"),
            (good.replace("botq: 1", "botq: \"1\""), "invalid"),
            (
                good.replace("rust,", "rust, size: {minutes: \"60\"},"),
                "invalid",
            ),
            ("#".repeat(FILE_MOST + 1), "65536"),
            (String::new(), ""),
        ] {
            let e = jobs(&text).expect_err(&text);
            assert!(e.to_lowercase().contains(says), "{text}: {e}");
            assert!(!e.contains('\n'), "{e}");
        }
        assert!(read::<Jobs>(b"\xff", 9).is_err_and(|e| e.contains("UTF-8")));
    }
}
