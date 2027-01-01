"""The generated feature status page and its drift check.

`docs/reference/features.toml` declares each feature: a name, one sentence,
where to read about it, and the facts that prove it (commands, SDK names and
installed journeys). Nobody writes a status there. `status` computes it from
the product: the command tree, `rflow.local.__all__`, the journeys the test
lanes run, the plan facets and commands of the earlier implementation, the open
rows of the refusal table and the acceptance bindings' routes.

`problems` is the drift check. A command, an exported name or a test lane
that no feature owns fails it, and so does a feature that names something
that no longer exists. The page therefore changes in the same commit as the
product, or the docs check fails.
"""

import ast
import csv
import json
import re
import tomllib
from dataclasses import dataclass, field
from fnmatch import fnmatchcase

DECLARATIONS = "docs/reference/features.toml"
PAGE = "reference/feature-status.md"
REFUSALS = "docs/reference/refusals.tsv"
LANE_PREFIXES = ("postgres-", "s3-")

AVAILABLE = "Available"
REFUSED = "Available, with refused combinations"
EARLIER = "Earlier implementation"
PLANNED = "Planned"
NOT_PLANNED = "Not planned"
FEATURE_KEYS = {
    "id", "area", "name", "summary", "guide", "commands", "sdk", "journeys", "old_route",
    "facets", "lifted_when", "refusal_codes", "replaced_by", "planned", "not_planned",
}


@dataclass
class Facts:
    """What the product says, gathered once from the checkout."""
    commands: set = field(default_factory=set)        # top-level `rflow` commands
    earlier_commands: set = field(default_factory=set)  # of the earlier implementation
    sdk: set = field(default_factory=set)             # rflow.local.__all__
    lanes: set = field(default_factory=set)           # journeys the test lanes run
    old_keys: set = field(default_factory=set)        # every old-route key
    old_keys_used: set = field(default_factory=set)   # named by an acceptance binding
    facets: set = field(default_factory=set)          # engine::legacy_facets
    refusals: list = field(default_factory=list)      # open (code, lifted_when) rows
    pages: set = field(default_factory=set)           # public pages, docs-relative


def bare(lane):
    """A lane's journey name without its backend prefixes."""
    while lane.startswith(LANE_PREFIXES):
        lane = lane.split("-", 1)[1]
    return lane


def owns(patterns, lane):
    return any(fnmatchcase(bare(lane), pattern) for pattern in patterns)


def load(root):
    with (root / DECLARATIONS).open("rb") as file:
        return tomllib.load(file)


def gather(root, *, cli_help, cli_groups, public_pages, legacy_facets_source):
    """Read the facts from the checkout at ``root``."""
    import sys
    from pathlib import Path
    # The lane tables and the old-route keys are this tool's own neighbours.
    tools = str(Path(__file__).resolve().parent)
    sys.path.insert(0, tools)
    try:
        import project
        import qualify_interpreters
    finally:
        sys.path.remove(tools)
    module = ast.parse((root / "python/rflow/local.py").read_text(encoding="utf-8"))
    exported = next(
        ast.literal_eval(node.value) for node in module.body
        if isinstance(node, ast.Assign)
        and any(getattr(target, "id", "") == "__all__" for target in node.targets))
    engine = (root / legacy_facets_source).read_text(encoding="utf-8")
    start = engine.index("pub fn legacy_facets(")
    facets = re.findall(r'\bfacet\(\s*"([a-z_]+)"', engine[start:engine.index("\n}\n", start)])
    with (root / REFUSALS).open(encoding="utf-8", newline="") as file:
        rows = list(csv.DictReader((line for line in file if not line.startswith("#")),
                                   delimiter="\t", quoting=csv.QUOTE_NONE))
    cases = json.loads((root / "contracts/acceptance.json").read_text(encoding="utf-8"))
    used = {key for case in cases["acceptance_cases"]
            for key in (case.get("current_binding") or {}).get("old_route", ())}
    earlier = {command.split()[0] for title, commands in cli_groups
               if title == "Earlier implementation" for command in commands}
    return Facts(
        commands={entry["path"][0] for entry in cli_help(root) if entry["path"]},
        earlier_commands=earlier,
        sdk=set(exported),
        lanes=set(qualify_interpreters.JOURNEYS),
        old_keys=set(project.OLD_ROUTE_JOURNEYS),
        old_keys_used=used,
        facets=set(facets),
        refusals=[(row["code"], row["lifted_when"]) for row in rows
                  if not row["lifted_when"].startswith("semantic:")],
        pages=set(public_pages),
    )


def refusal_codes(feature, facts):
    """The open refusal rows a feature owns: those with one of its reasons, and,
    when it names `refusal_codes` patterns, a matching code."""
    patterns = feature.get("refusal_codes")
    return sorted(
        code for code, reason in facts.refusals
        if reason in feature.get("lifted_when", ())
        and (not patterns or any(fnmatchcase(code, pattern) for pattern in patterns)))


def status(feature, facts):
    """The status of one declared feature, and the refusal codes it still has."""
    if "not_planned" in feature:
        return NOT_PLANNED, []
    if feature.get("planned"):
        return PLANNED, []
    if (set(feature.get("old_route", ())) & facts.old_keys_used
            or set(feature.get("commands", ())) & facts.earlier_commands
            or set(feature.get("facets", ())) & facts.facets):
        return EARLIER, []
    if not feature.get("journeys"):
        raise ValueError(
            f"feature {feature['id']}: name a journey that proves it, or declare it planned")
    codes = refusal_codes(feature, facts)
    return (REFUSED if codes else AVAILABLE), codes


def problems(declarations, facts):
    """Every way the declarations and the product disagree."""
    found = []
    features = declarations.get("feature", [])
    unmapped = declarations.get("unmapped", {})
    areas = {area["id"] for area in declarations.get("area", [])}
    ids = [feature.get("id") for feature in features]
    for name in sorted({name for name in ids if ids.count(name) > 1}, key=str):
        found.append(f"feature id {name} is declared twice")
    for feature in features:
        label = f"feature {feature.get('id')}"
        for key in sorted(feature.keys() - FEATURE_KEYS):
            found.append(f"{label}: unknown key {key}")
        for key in ("id", "area", "name", "summary"):
            if not feature.get(key):
                found.append(f"{label}: {key} is required")
        if feature.get("area") not in areas:
            found.append(f"{label}: area {feature.get('area')} is not declared")
        for command in feature.get("commands", ()):
            if command not in facts.commands:
                found.append(f"{label}: rflow has no command {command}")
        for name in feature.get("sdk", ()):
            if name not in facts.sdk:
                found.append(f"{label}: rflow.local does not export {name}")
        for pattern in feature.get("journeys", ()):
            if not any(fnmatchcase(bare(lane), pattern) for lane in facts.lanes):
                found.append(f"{label}: no test lane runs journey {pattern}")
        for key in feature.get("old_route", ()):
            if key not in facts.old_keys:
                found.append(f"{label}: {key} is not an earlier-implementation key")
        reasons = {reason for _, reason in facts.refusals}
        for reason in feature.get("lifted_when", ()):
            if reason not in reasons:
                found.append(f"{label}: no open refusal row has lifted_when {reason!r}")
        if feature.get("lifted_when") and not refusal_codes(feature, facts):
            found.append(f"{label}: no open refusal row matches its refusal_codes")
        guide = feature.get("guide")
        if guide and guide not in facts.pages:
            found.append(f"{label}: guide {guide} is not a public page")
        if feature.get("replaced_by") and feature["replaced_by"] not in ids:
            found.append(f"{label}: replaced_by names no feature")
        shipped = [key for key in ("commands", "sdk", "journeys") if feature.get(key)]
        if (feature.get("planned") or "not_planned" in feature) and shipped:
            found.append(f"{label}: it names {', '.join(shipped)}, so it has shipped: "
                         "remove planned and declare what proves it")
        elif not (feature.get("planned") or "not_planned" in feature):
            try:
                status(feature, facts)
            except ValueError as error:
                found.append(str(error))

    def owned(key):
        return {item for feature in features for item in feature.get(key, ())}

    def excused(key):
        return set(unmapped.get(key, {}))

    for command in sorted(facts.commands - owned("commands") - excused("commands")):
        found.append(f"command rflow {command} belongs to no feature")
    for name in sorted(facts.sdk - owned("sdk") - excused("sdk")):
        found.append(f"rflow.local.{name} belongs to no feature")
    patterns = owned("journeys") | excused("journeys")
    for lane in sorted(lane for lane in facts.lanes if not owns(patterns, lane)):
        found.append(f"test lane {lane} belongs to no feature")
    for key in sorted(facts.old_keys_used - owned("old_route")):
        found.append(f"earlier-implementation key {key} belongs to no feature")
    for facet in sorted(facts.facets - owned("facets")):
        found.append(f"earlier-implementation plan facet {facet} belongs to no feature")
    shown = {code for feature in features for code in refusal_codes(feature, facts)}
    for code, reason in sorted(facts.refusals):
        if code not in shown:
            found.append(f"refusal {code} ({reason}) belongs to no feature")
    for key in ("commands", "sdk"):
        for item in sorted(excused(key) - getattr(facts, key)):
            found.append(f"[unmapped].{key} names {item}, which does not exist")
    for pattern in sorted(excused("journeys")):
        if not any(fnmatchcase(bare(lane), pattern) for lane in facts.lanes):
            found.append(f"[unmapped].journeys names {pattern}, which no test lane runs")
    return found


def link(page, title):
    depth = PAGE.count("/")
    return f"[{title}]({'../' * depth}{page})"


def render(declarations, facts, titles):
    """The page text. ``titles`` maps a public page to its title."""
    features = declarations["feature"]
    by_id = {feature["id"]: feature for feature in features}
    states = {feature["id"]: status(feature, facts) for feature in features}
    counts = {name: sum(1 for state, _ in states.values() if state == name)
              for name in (AVAILABLE, REFUSED, EARLIER, PLANNED, NOT_PLANNED)}

    def interface(feature):
        names = [f"`rflow {command}`" for command in feature.get("commands", ())]
        names += [f"`{name}`" for name in feature.get("sdk", ())]
        return ", ".join(names)

    lines = [
        "# Feature status\n",
        "\n",
        "<!-- Generated by `python3 tools/public_docs.py generate` from "
        "docs/reference/features.toml and the product's command tree, SDK exports, "
        "test lanes and refusal table. Do not edit by hand. -->\n",
        "\n",
        "This page lists every feature of RustFlow and its status in this build. "
        "The statuses are computed from the product itself when the documentation "
        "is built, so the page cannot say something the code does not do.\n",
        "\n",
        "| Status | Meaning | Features |\n",
        "| --- | --- | --- |\n",
        f"| **{AVAILABLE}** | Runs on the execution engine, on SQLite and PostgreSQL, and "
        f"is tested through the installed `rflow` command. | {counts[AVAILABLE]} |\n",
        f"| **{REFUSED}** | Available, but refused together with some other features. "
        f"The refusal names a diagnostic code. | {counts[REFUSED]} |\n",
        f"| **{EARLIER}** | Works, but on an earlier implementation with its own commands. "
        f"It is being moved to the execution engine, and does not combine with the "
        f"features above. | {counts[EARLIER]} |\n",
        f"| **{PLANNED}** | Not implemented yet. | {counts[PLANNED]} |\n",
        f"| **{NOT_PLANNED}** | A deliberate omission. | {counts[NOT_PLANNED]} |\n",
        "\n",
        "RustFlow is an Alpha Preview: an available feature works as documented, "
        "but its interface and stored formats can still change.\n",
    ]
    def named(feature):
        guide = feature.get("guide")
        return link(guide, feature["name"]) if guide else feature["name"]

    refused = []
    for area in declarations["area"]:
        rows = [feature for feature in features if feature["area"] == area["id"]
                and states[feature["id"]][0] in (AVAILABLE, REFUSED)]
        if not rows:
            continue
        lines += ["\n", f"## {area['title']}\n", "\n",
                  "| Feature | What it does | Status |\n",
                  "| --- | --- | --- |\n"]
        for feature in rows:
            state, codes = states[feature["id"]]
            if codes:
                refused.append((feature, codes))
            shown = f"[{state}](#refused-combinations)" if codes else state
            lines.append(f"| {named(feature)} | {feature['summary']} | {shown} |\n")
    if refused:
        lines += ["\n", "## Refused combinations\n", "\n",
                  "These features are available, and a plan that combines them with "
                  "certain other features or options is refused before anything runs. "
                  "Each code links to its message and what to do.\n", "\n"]
        for feature, codes in refused:
            lines.append(f"- **{feature['name']}:** " + ", ".join(
                f"[`{code}`](diagnostics.md#{code})" for code in codes) + "\n")
    earlier = [feature for feature in features if states[feature["id"]][0] == EARLIER]
    if earlier:
        lines += ["\n", "## Earlier implementation\n", "\n",
                  "These work today on an earlier implementation. Each has its own "
                  "commands and databases, and none of them combines with a project "
                  "target. New work should use the feature in the last column.\n", "\n",
                  "| Feature | What it does | Commands and SDK names | Use instead |\n",
                  "| --- | --- | --- | --- |\n"]
        for feature in earlier:
            instead = by_id.get(feature.get("replaced_by"))
            use = ""
            if instead is not None:
                use = named(instead)
            lines.append(f"| {feature['name']} | {feature['summary']} | "
                         f"{interface(feature)} | {use} |\n")
    for title, state, key in (("Planned", PLANNED, None), ("Not planned", NOT_PLANNED,
                                                            "not_planned")):
        rows = [feature for feature in features if states[feature["id"]][0] == state]
        if not rows:
            continue
        lines += ["\n", f"## {title}\n", "\n"]
        if key is None:
            lines += ["These are intended and not implemented. No dates are given: a "
                      "feature moves up this page when it works end to end in the "
                      "installed package.\n", "\n"]
        for feature in rows:
            reason = f" {feature[key]}" if key else ""
            lines.append(f"- **{feature['name']}.** {feature['summary']}{reason}\n")
    return "".join(lines)


def status_note(feature_ids, declarations, facts, page):
    """The body of a guide's `<!-- generated: status ID ... -->` region.

    Empty while every named feature is plainly Available; otherwise one
    admonition with a line per feature that is not. ``page`` is the guide's
    docs-relative path, for the links.
    """
    by_id = {feature["id"]: feature for feature in declarations.get("feature", [])}
    if unknown := [name for name in feature_ids if name not in by_id]:
        raise ValueError(f"{page}: the status region names no feature {', '.join(unknown)}")
    if len(set(feature_ids)) != len(feature_ids):
        raise ValueError(f"{page}: the status region names a feature twice")
    up = "../" * page.count("/")
    lines = []
    for name in feature_ids:
        feature = by_id[name]
        state, codes = status(feature, facts)
        if state == AVAILABLE:
            continue
        if state == REFUSED:
            text = ("available; a plan that combines it with certain other features "
                    "or options is refused before anything runs: " + ", ".join(
                        f"[`{code}`]({up}reference/diagnostics.md#{code})" for code in codes)
                    + ".")
        elif state == EARLIER:
            text = ("runs on an earlier implementation with its own commands, and does "
                    "not combine with a project target.")
            instead = by_id.get(feature.get("replaced_by"))
            if instead is not None:
                target = instead.get("guide")
                use = (f"[{instead['name']}]({up}{target})" if target
                       else instead["name"])
                text += f" Use {use} instead."
        elif state == PLANNED:
            text = "not implemented yet."
        else:
            text = f"not planned. {feature['not_planned']}"
        lines.append(f"    **{feature['name']}:** {text}\n")
    if not lines:
        return ""
    return ("\n!!! info \"Status\"\n\n" + "\n".join(lines)
            + f"\n    [Feature status]({up}{PAGE}) lists every feature.\n\n")
