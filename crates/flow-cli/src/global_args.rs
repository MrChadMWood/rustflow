//! Global switches are recognized only outside command-option values. Command
//! parsers retain validation/ownership of their own literal argv transport.
use std::ffi::{OsStr, OsString};

pub struct Globals {
    pub args: Vec<OsString>,
    pub json: usize,
    pub observation: usize,
    pub no_timing: usize,
}

fn arity(flag: &OsStr) -> usize {
    match flag.to_str() {
        #[cfg(feature = "operator-sqlite-exact-upstream")]
        Some("--work-limit") => 1,
        Some("--select-output") => 2,
        Some("--secret-env") => 3,
        Some("--postgres-socket") => 6,
        Some(
            "--profile"
            | "--archive-budget"
            | "--workflow"
            | "--output"
            | "--workspace"
            | "--intent"
            | "--plan-intent"
            | "--save-intent"
            | "--interpreter"
            | "--cwd"
            | "--resources"
            | "--allow-resource"
            | "--partition-space"
            | "--partition-index"
            | "--select-task"
            | "--partition-time-axis"
            | "--mapping-relation"
            | "--after"
            | "--limit"
            | "--cut"
            | "--head"
            | "--at"
            | "--bind"
            | "--session-cap-file"
            | "--session-ms"
            | "--request-ms"
            | "--cursor-ms"
            | "--max-requests"
            | "--coordinate"
            | "--exact-consumption"
            | "--exact-capture-window-delivery"
            | "--input",
        ) => 1,
        _ => 0,
    }
}

struct Positionals {
    command: bool,
    remaining: usize,
    action: bool,
    inspect_options: bool,
}
impl Positionals {
    fn new(args: &[OsString]) -> Self {
        let inspect_options =
            unpositioned_option(args, "--workspace") || unpositioned_option(args, "--intent");
        Self {
            command: false,
            remaining: 0,
            action: false,
            inspect_options,
        }
    }
    fn consume(&mut self, arg: &OsStr) -> bool {
        if !self.command {
            self.command = true;
            self.remaining = match arg.to_str() {
                Some("asset" | "check") => {
                    self.action = true;
                    1
                }
                Some(
                    "run" | "compile" | "plan" | "apply" | "plan-inspect" | "identity" | "value"
                    | "identifiers" | "history" | "config" | "bindings",
                ) => 1,
                Some("inspect") if !self.inspect_options => 1,
                _ => 0,
            };
            return true;
        }
        if self.remaining == 0 {
            return false;
        }
        self.remaining -= 1;
        if self.action {
            self.action = false;
            self.remaining = usize::from(!matches!(arg.to_str(), Some("list" | "published")));
        }
        true
    }
}
fn unpositioned_option(args: &[OsString], name: &str) -> bool {
    let mut index = 0;
    while let Some(arg) = args.get(index) {
        if arg == name {
            return true;
        }
        index += 1 + arity(arg);
    }
    false
}

pub fn extract(input: Vec<OsString>) -> Globals {
    let mut result = Globals {
        args: Vec::new(),
        json: 0,
        observation: 0,
        no_timing: 0,
    };
    let mut positionals = Positionals::new(&input);
    let mut args = input.into_iter();
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--json") => result.json += 1,
            Some("--startup-observation") => result.observation += 1,
            Some("--no-startup-timing") => result.no_timing += 1,
            _ => {
                let count = if positionals.consume(&arg) {
                    0
                } else {
                    arity(&arg)
                };
                result.args.push(arg);
                result.args.extend(args.by_ref().take(count));
            }
        }
    }
    result
}

pub fn option_value<'a>(args: &'a [OsString], name: &str) -> Option<&'a OsStr> {
    option_index(args, name)
        .and_then(|index| args.get(index + 1))
        .map(OsString::as_os_str)
}

pub fn has_option(args: &[OsString], name: &str) -> bool {
    option_index(args, name).is_some()
}

fn option_index(args: &[OsString], name: &str) -> Option<usize> {
    let mut index = 0;
    let mut positionals = Positionals::new(args);
    while let Some(arg) = args.get(index) {
        if positionals.consume(arg) {
            index += 1;
            continue;
        }
        if arg == name {
            return Some(index);
        }
        index += 1 + arity(arg);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_delivery_selectors_own_their_literal_file_paths() {
        for selector in ["--exact-consumption", "--exact-capture-window-delivery"] {
            let input = [
                "catalog",
                "export-sqlite",
                "db",
                "snapshot",
                "run",
                selector,
                "--json",
                "--json",
            ];
            let globals = extract(input.map(OsString::from).into());
            assert_eq!(globals.json, 1);
            assert_eq!(
                globals.args,
                input[..7].iter().map(OsString::from).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn coordinate_owns_its_literal_value_not_a_global_switch() {
        let input = ["asset", "published", "--coordinate", "--json", "--json"];
        let globals = extract(input.map(OsString::from).into());
        assert_eq!(globals.json, 1);
        assert_eq!(
            globals.args,
            input[..4].iter().map(OsString::from).collect::<Vec<_>>()
        );
        // A source filename remains positional even when it spells this flag.
        let globals = extract(["run", "--coordinate", "--json"].map(OsString::from).into());
        assert_eq!(globals.json, 1);
        assert_eq!(globals.args, ["run", "--coordinate"].map(OsString::from));
    }

    #[test]
    fn historical_acceptance_owns_its_literal_value() {
        let input = ["asset", "published", "--at", "--json", "--json"];
        let globals = extract(input.map(OsString::from).into());
        assert_eq!(globals.json, 1);
        assert_eq!(
            globals.args,
            input[..4].iter().map(OsString::from).collect::<Vec<_>>()
        );
        assert_eq!(
            option_value(&globals.args, "--at"),
            Some(OsStr::new("--json"))
        );
    }

    #[test]
    fn serve_options_own_literal_global_and_profile_switch_values() {
        for flag in [
            "--bind",
            "--session-cap-file",
            "--session-ms",
            "--request-ms",
            "--cursor-ms",
            "--max-requests",
        ] {
            for value in [
                "--json",
                "--startup-observation",
                "--no-startup-timing",
                "--profile",
            ] {
                let input = [
                    "serve",
                    flag,
                    value,
                    "--profile",
                    "actual-profile",
                    "--json",
                ];
                let globals = extract(input.map(OsString::from).into());
                assert_eq!(
                    (globals.json, globals.observation, globals.no_timing),
                    (1, 0, 0)
                );
                assert_eq!(
                    globals.args,
                    input[..5].iter().map(OsString::from).collect::<Vec<_>>()
                );
                assert_eq!(option_value(&globals.args, flag), Some(OsStr::new(value)));
                assert_eq!(
                    option_value(&globals.args, "--profile"),
                    Some(OsStr::new("actual-profile"))
                );
            }
        }
    }

    #[test]
    fn saved_plan_options_own_values_and_positionals_do_not_hide_profile() {
        for flag in ["--plan-intent", "--save-intent"] {
            for value in [
                "--json",
                "--startup-observation",
                "--no-startup-timing",
                "--profile",
            ] {
                let input = [
                    "plan",
                    "source.py",
                    flag,
                    value,
                    "--profile",
                    "actual-profile",
                    "--json",
                ];
                let globals = extract(input.map(OsString::from).into());
                assert_eq!(
                    (globals.json, globals.observation, globals.no_timing),
                    (1, 0, 0)
                );
                assert_eq!(option_value(&globals.args, flag), Some(OsStr::new(value)));
                assert_eq!(
                    option_value(&globals.args, "--profile"),
                    Some(OsStr::new("actual-profile"))
                );
            }
        }
        for command in ["plan", "apply", "plan-inspect"] {
            let input = [
                command,
                "--profile",
                "--profile",
                "actual-profile",
                "--json",
            ];
            let globals = extract(input.map(OsString::from).into());
            assert_eq!(globals.json, 1);
            assert_eq!(
                option_value(&globals.args, "--profile"),
                Some(OsStr::new("actual-profile"))
            );
        }
    }
}
#[test]
fn postgres_socket_owns_its_literal_values() {
    let args = [
        "recovery",
        "list",
        "--postgres-socket",
        "/socket",
        "5432",
        "--json",
        "operator",
        "space",
        "inc",
        "--limit",
        "1",
        "--json",
    ];
    let parsed = extract(args.into_iter().map(OsString::from).collect());
    assert_eq!(parsed.json, 1);
    assert_eq!(parsed.args[5], "--json");
}
