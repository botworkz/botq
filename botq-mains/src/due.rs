//! Decides which images to build. An image is due if its sources differ between main and the newest commit that has a
//! result, or once a week if anything on main has changed. This depends only on the state of main, so missed checks,
//! restarts and several merges at once all lead to the same result. The same rules apply to a failed image, unless
//! somebody requests it earlier.

use std::collections::{BTreeMap, BTreeSet};

use botq_contract::job::{Job, Jobs, FILE as JOBS};

use crate::{
    form::{Mains, FILE},
    git::Git,
    shop::Shop,
    Image,
};

/// An image is built again after this time if anything on main has changed. So a path that is missing in `mains.yaml`
/// goes unnoticed for a week at most.
const WEEK_SECS: u64 = 7 * 24 * 3600;

/// Returns the images to build at the newest commit, in waves: the images in a wave only depend on earlier waves. If a
/// due image depends on another one that doesn't exist at this commit, that one is built too.
pub fn due(
    git: &Git,
    shop: &Shop,
    repo: &str,
    commits: &[String],
    now: u64,
) -> Result<(Mains, Vec<Vec<String>>), String> {
    let head = commits.first().ok_or(format!("{repo} has no commit"))?;
    let read = |commit: &str| {
        let text = git.file(repo, commit, FILE).map_err(|e| e.to_string())?;
        text.map(|t| Mains::read(&t)).transpose()
    };
    let Some(mains) = read(head)? else {
        return Err(format!("{repo} has no {FILE}"));
    };
    // The job definitions count as sources too. A file that can't be parsed has no jobs; the error is reported when the
    // jobs are queued.
    let jobs = |commit: &str| -> Result<BTreeMap<String, Job>, String> {
        let text = git.file(repo, commit, JOBS).map_err(|e| e.to_string())?;
        let read = text.and_then(|t| serde_saphyr::from_str::<Jobs>(&t).ok());
        Ok(read.map(|j| j.jobs).unwrap_or_default())
    };
    let by = jobs(head)?;
    let mut wanted = BTreeSet::new();
    for name in mains.images.keys() {
        let ended = shop.ended(repo, name).map_err(|e| e.to_string())?;
        let last = commits.iter().find(|c| ended.contains(*c));
        if match last {
            None => true,
            Some(last) if last == head => false,
            Some(last) => {
                let i = Image {
                    repo: repo.into(),
                    name: name.clone(),
                    commit: last.clone(),
                };
                let at = shop.asked_at(&i).map_err(|e| e.to_string())?;
                // A changed entry in `mains.yaml` counts as a change, also that of an image that it depends on.
                let then = read(last).ok().flatten();
                let all = mains.with_first(name);
                let by_then = jobs(last)?;
                let same = |n: &&str| {
                    let now = &mains.images[*n];
                    let mut of = now.tests.iter().chain([&now.build]);
                    let form = then.as_ref().and_then(|t| t.images.get(*n));
                    form == Some(now) && of.all(|j| by.get(j) == by_then.get(j))
                };
                let paths: Vec<String> = all
                    .iter()
                    .flat_map(|n| mains.images[*n].paths.clone())
                    .collect();
                at + WEEK_SECS < now
                    || !all.iter().all(same)
                    || git
                        .differs(repo, last, head, &paths)
                        .map_err(|e| e.to_string())?
            }
        } {
            wanted.insert(name.clone());
        }
    }
    let mut all = BTreeSet::new();
    for name in &wanted {
        for first in mains.with_first(name) {
            let i = Image {
                repo: repo.into(),
                name: first.into(),
                commit: head.clone(),
            };
            if wanted.contains(first) || !shop.whole(&i).map_err(|e| e.to_string())? {
                all.insert(first.to_string());
            }
        }
    }
    let mut waves: Vec<Vec<String>> = Vec::new();
    for wave in mains.waves()? {
        let of = wave.into_iter().filter(|n| all.contains(*n));
        waves.push(of.map(String::from).collect());
    }
    waves.retain(|w| !w.is_empty());
    Ok((mains, waves))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        git::tests::Forge,
        place::Dir,
        shop::{tests::made, Shop},
    };

    const TWO: &str = "
mains: 1
images:
  alone: {is: container, build: alone, file: a.tar, paths: [alone]}
  base: {is: container, build: base, file: b.tar, paths: [base]}
  top: {is: container, build: top, file: t.tar, first: [base], paths: [top]}
";

    #[test]
    fn finds_due_images() {
        let (forge, home) = (Forge::empty(), tempfile::tempdir().unwrap());
        let git = Git::new(&home.path().join("git")).unwrap();
        let place = Dir::new(&home.path().join("place")).unwrap();
        let shop = Shop(&place);
        let look = |now| {
            git.fetch("r", &forge.url()).unwrap();
            let commits = git.newest("r").unwrap();
            let waves = due(&git, &shop, "r", &commits, now).map(|(_, waves)| waves)?;
            Ok::<_, String>(waves.iter().map(|w| w.join(" ")).collect::<Vec<_>>())
        };
        let ends = |names: &[&str], commit: &str, at, result: &str| {
            for name in names {
                made(
                    &shop,
                    &Image {
                        repo: "r".into(),
                        name: name.to_string(),
                        commit: commit.into(),
                    },
                    at,
                    result,
                );
            }
        };
        forge.commit(&[("alone/x", "1")]);
        assert!(look(0).unwrap_err().contains("no mains.yaml"));
        let a = forge.commit(&[(FILE, TWO), ("base/x", "1"), ("top/x", "1")]);
        assert_eq!(look(0).unwrap(), ["alone base", "top"]);
        ends(&["alone", "base", "top"], &a, 1, "pass");
        assert!(look(2).unwrap().is_empty());

        // None of the sources changes, for a week.
        forge.commit(&[("other", "1"), ("top/README.md", "1")]);
        assert!(look(2).unwrap().is_empty());
        assert_eq!(look(WEEK_SECS + 2).unwrap(), ["alone base", "top"]);

        // The images that depend on it are due too, and its dependencies are built at the same commit.
        forge.commit(&[("base/x", "2")]);
        assert_eq!(look(2).unwrap(), ["base", "top"]);
        let b = forge.commit(&[("top/x", "2")]);
        ends(&["base"], &b, 2, "pass");
        assert_eq!(look(2).unwrap(), ["top"]);
        ends(&["top"], &b, 2, "fail: no");
        assert!(look(2).unwrap().is_empty());
        let c = forge.commit(&[("top/x", "3")]);
        assert_eq!(look(2).unwrap(), ["base", "top"]);

        // A changed entry in `mains.yaml`.
        ends(&["base", "top"], &c, 3, "pass");
        forge.commit(&[(FILE, &TWO.replace("build: alone", "build: other"))]);
        assert_eq!(look(3).unwrap(), ["alone"]);
        // A changed job, and a changed job of a dependency.
        let with = |run: &str| format!("botq: 1\njobs: {{base: {{where: image, run: [{run}]}}}}\n");
        let d = forge.commit(&[(JOBS, &with("one"))]);
        ends(&["alone", "base", "top"], &d, 4, "pass");
        forge.commit(&[("other", "2")]);
        assert!(look(4).unwrap().is_empty());
        forge.commit(&[(JOBS, &with("two"))]);
        assert_eq!(look(4).unwrap(), ["base", "top"]);
        // A changed test job.
        let tested = TWO.replace("file: a.tar,", "file: a.tar, tests: [t],");
        let test = |run: &str| format!("botq: 1\njobs: {{t: {{where: scripts, run: [{run}]}}}}\n");
        let e = forge.commit(&[(FILE, &tested), (JOBS, &test("one"))]);
        ends(&["alone", "base", "top"], &e, 5, "pass");
        assert!(look(5).unwrap().is_empty());
        forge.commit(&[(JOBS, &test("two"))]);
        assert_eq!(look(5).unwrap(), ["alone"]);
        forge.commit(&[(FILE, "mains: 2")]);
        assert!(look(3).is_err());
    }
}
