//! The usage text of the command a usage error refers to.
//!
//! The `rflow` command line in `python/rflow/_local_deployment.py` owns the
//! usage of the shared-deployment nouns (`rflow deploy`, `rflow schedules`,
//! ...), which reach this binary with their arguments unparsed. A usage
//! error prints the lines of the typed command from that one text; any
//! other command names itself and its `--help`.

use std::ffi::OsString;

const DEPLOYMENT_SOURCE: &str = include_str!("../../../../../python/rflow/_local_deployment.py");

/// The `usage:` lines of the deployment command text, without the header.
fn deployment_usage() -> &'static str {
    const START: &str = "_USAGE = \"\"\"usage:\n";
    let text = DEPLOYMENT_SOURCE
        .split_once(START)
        .map_or("", |(_, rest)| rest);
    text.split_once("\ncommands:\n")
        .map_or("", |(usage, _)| usage)
}

/// The usage lines of `rflow NOUN VERB` (continuation lines included):
/// those whose verb, or one of its `a|b` alternatives, is `verb`, or every
/// line of `noun` when none matches or there is no verb.
fn lines(noun: &str, verb: Option<&str>) -> Vec<&'static str> {
    let mut entries: Vec<(Vec<&str>, Vec<&'static str>)> = Vec::new();
    for line in deployment_usage().lines() {
        if let Some(command) = line.strip_prefix("  rflow ") {
            let words: Vec<&str> = command.split_whitespace().collect();
            entries.push((words, vec![line]));
        } else if let Some((_, lines)) = entries.last_mut() {
            lines.push(line);
        }
    }
    let of_noun = |(words, _): &&(Vec<&str>, Vec<&'static str>)| words.first() == Some(&noun);
    let verbs = |words: &[&str]| -> bool {
        verb.is_some_and(|verb| {
            words
                .get(1)
                .is_some_and(|word| word.split('|').any(|w| w == verb))
        })
    };
    let matched: Vec<&'static str> = entries
        .iter()
        .filter(of_noun)
        .filter(|(words, _)| verbs(words))
        .flat_map(|(_, lines)| lines.iter().copied())
        .collect();
    if !matched.is_empty() {
        return matched;
    }
    entries
        .iter()
        .filter(of_noun)
        .flat_map(|(_, lines)| lines.iter().copied())
        .collect()
}

/// The message of a usage error for the command line `args` (without the
/// program name).
pub(crate) fn message(args: &[OsString]) -> String {
    let words: Vec<&str> = args
        .iter()
        .map_while(|arg| arg.to_str())
        .take_while(|arg| !arg.starts_with('-'))
        .take(2)
        .collect();
    let Some(&noun) = words.first() else {
        return "usage: rflow COMMAND ...; `rflow --help` lists the commands".to_owned();
    };
    // `rflow run --target` reaches this binary as `deploy submit` and
    // `worker`; a bare `run` is the local command's.
    let usage = if super::deployment::owns(args) {
        lines(noun, words.get(1).copied())
    } else {
        Vec::new()
    };
    if usage.is_empty() {
        return format!(
            "usage: invalid arguments for `rflow {noun}`; `rflow {noun} --help` shows its usage"
        );
    }
    format!("usage:\n{}", usage.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::message;
    use std::ffi::OsString;

    fn of(args: &[&str]) -> String {
        message(&args.iter().map(OsString::from).collect::<Vec<_>>())
    }

    #[test]
    fn a_usage_error_prints_the_typed_commands_usage() {
        let list = of(&["schedules", "list", "--bogus"]);
        assert!(
            list.starts_with("usage:\n  rflow schedules list "),
            "{list}"
        );
        assert!(list.contains("[--after NAME] [--limit N]"), "{list}");
        assert!(!list.contains("schedules show"), "{list}");
        assert!(
            !list.contains("flow-local") && !list.contains("--workers"),
            "{list}"
        );

        // `a|b` verbs and a command's several forms.
        let pause = of(&["backfills", "resume", "x"]);
        assert!(
            pause.contains("rflow backfills pause|resume NAME"),
            "{pause}"
        );
        let create = of(&["backfills", "create"]);
        assert_eq!(
            create.matches("rflow backfills create").count(),
            3,
            "{create}"
        );

        // A noun without verbs, and an unknown verb: the noun's usage.
        assert!(of(&["worker", "--slots"]).starts_with("usage:\n  rflow worker ("));
        let unknown = of(&["limits", "frobnicate"]);
        assert!(unknown.contains("rflow limits list") && unknown.contains("rflow limits resume"));

        // A command the deployment text does not describe names its help.
        assert!(of(&["run", "--db", "x"]).starts_with("usage: invalid arguments for `rflow run`"));
        assert_eq!(
            of(&["runs", "list", "--bogus"]),
            "usage: invalid arguments for `rflow runs`; `rflow runs --help` shows its usage"
        );
    }
}
