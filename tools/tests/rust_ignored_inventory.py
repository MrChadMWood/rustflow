"""Static inventory of ignored Rust integration tests and the variables they read.

This is a conservative source scan for the gate's fixture inventory test, not a
Rust parser: it follows `mod` declarations (including `#[path]`), inline
modules, `#[cfg(feature = ...)]` gates, string constants and same-target calls.
"""

import re
from dataclasses import dataclass
from pathlib import Path

ENV = re.compile(r'"(RUSTFLOW_TEST_[A-Z0-9_]+)"')
# Other fixture variables, read directly by name.
READ = re.compile(r'\bvar(?:_os)?\(\s*"([A-Z][A-Z0-9_]*(?:PG|POSTGRES)[A-Z0-9_]*)"\s*\)')
CONST = re.compile(r'\bconst\s+(\w+)\s*:\s*&(?:\'static\s+)?str\s*=\s*"(RUSTFLOW_TEST_[A-Z0-9_]+)"')
CALL = re.compile(r"(?:\b([A-Z]\w*)::)?\b([A-Za-z_]\w*)\s*(?:::<[^()]*>)?\s*\(")
TYPE = re.compile(r"\b(?:struct|enum|trait|type)\s+([A-Z]\w*)")
IDENT = re.compile(r"\b[A-Z_][A-Z0-9_]+\b")


@dataclass(frozen=True)
class Ignored:
    target: str
    path: str
    features: frozenset
    env: frozenset

    @property
    def key(self):
        return f"{self.target}::{self.path}"


def mask(text):
    """Blank comments and literal contents, keeping offsets, for structure scans."""
    out = list(text)
    i, n = 0, len(text)

    def blank(start, end):
        for k in range(start, end):
            if out[k] != "\n":
                out[k] = " "

    while i < n:
        c = text[i]
        if text.startswith("//", i):
            end = text.find("\n", i)
            end = n if end < 0 else end
            blank(i, end)
            i = end
        elif text.startswith("/*", i):
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif text.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            blank(i, j)
            i = j
        elif (m := re.match(r'b?r(#*)"', text[i:i + 300])) and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_")):
            close = '"' + m.group(1)
            end = text.find(close, i + m.end())
            end = n if end < 0 else end + len(close)
            blank(i + m.end(), end - len(close))
            i = end
        elif c == '"':
            j = i + 1
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            blank(i + 1, j)
            i = j + 1
        elif c == "'" and (text[i + 1:i + 2] == "\\" or text[i + 2:i + 3] == "'"):
            j = text.find("'", i + 2 if text[i + 1] != "\\" else i + 3)
            blank(i + 1, j)
            i = j + 1
        else:
            i += 1
    return "".join(out)


def block_end(masked, start):
    """Offset just past the `{...}` block opening at or after start."""
    open_ = masked.index("{", start)
    depth = 0
    for k in range(open_, len(masked)):
        if masked[k] == "{":
            depth += 1
        elif masked[k] == "}":
            depth -= 1
            if not depth:
                return k + 1
    raise ValueError("unbalanced braces")


def attributes(masked, text, start):
    """Original text of the outer attributes and modifiers before an item."""
    k = start
    while k > 0 and masked[k - 1] not in ";}{":
        k -= 1
    # An attribute's own brackets cannot contain ; } {, so k is the item boundary.
    return text[k:start]


def features(attrs):
    return {
        feature
        for cfg in re.findall(r"#!?\[cfg\((.*?)\)\]", attrs, re.S)
        for feature in re.findall(r'feature\s*=\s*"([^"]+)"', cfg)
    }


class Target:
    def __init__(self, root, name, mod_rs=True):
        self.name = name
        self.files = {}  # path -> (text, masked)
        self.functions = []  # (file, name, start, end, module path, features, attrs)
        self.consts = {}
        self.types = {"Self"}
        self._walk(root / f"{name}.rs", (), set(), root, mod_rs=mod_rs)

    def _walk(self, path, modules, gates, directory, mod_rs):
        text = path.read_text()
        masked = mask(text)
        self.files[path] = (text, masked)
        gates = gates | features(text[: len(text) - len(text.lstrip())] + "".join(
            re.findall(r"^#!\[cfg\(.*?\)\]", text, re.M)))
        self.consts.update({name: value for name, value in CONST.findall(text)})
        self.types.update(TYPE.findall(masked))
        inline = [
            (m.group(1), m.start(), block_end(masked, m.end() - 1))
            for m in re.finditer(r"\bmod\s+(\w+)\s*\{", masked)
        ]

        def scope(offset):
            names, cfg = list(modules), set(gates)
            for name, start, end in inline:
                if start < offset < end:
                    names.append(name)
                    cfg |= features(attributes(masked, text, start))
            return tuple(names), cfg

        own = directory if mod_rs else directory / path.stem
        for m in re.finditer(r"\bmod\s+(\w+)\s*;", masked):
            attrs = attributes(masked, text, m.start())
            names, cfg = scope(m.start())
            explicit = re.search(r'#\[path\s*=\s*"([^"]+)"\]', attrs)
            if explicit:
                child = path.parent / explicit.group(1)
            else:
                nested = own.joinpath(*names[len(modules):])
                child = nested / f"{m.group(1)}.rs"
                if not child.exists():
                    child = nested / m.group(1) / "mod.rs"
            if not child.exists():
                continue  # Another platform's module; nothing here selects it.
            self._walk(
                child, (*names, m.group(1)), cfg | features(attrs),
                child.parent, mod_rs=explicit is not None or child.name == "mod.rs",
            )
        for m in re.finditer(r"\bfn\s+(\w+)", masked):
            brace, semi = masked.find("{", m.end()), masked.find(";", m.end())
            if brace < 0 or 0 <= semi < brace:
                continue
            attrs = attributes(masked, text, m.start())
            names, cfg = scope(m.start())
            self.functions.append((
                path, m.group(1), m.start(), block_end(masked, m.end()), names,
                frozenset(cfg | features(attrs)), attrs,
            ))

    def env(self, function, seen=None):
        seen = set() if seen is None else seen
        path, _, start, end, *_ = function
        if function[:3] in seen:
            return set()
        seen.add(function[:3])
        text, masked = self.files[path]
        body = text[start:end]
        found = set(ENV.findall(body)) | set(READ.findall(body))
        found |= {self.consts[name] for name in IDENT.findall(masked[start:end]) if name in self.consts}
        for owner, name in set(CALL.findall(masked[start:end])):
            if owner and owner not in self.types:
                continue  # A method of a type defined outside this test target.
            local = [f for f in self.functions if f[1] == name and f[0] == path]
            for callee in local or [f for f in self.functions if f[1] == name]:
                found |= self.env(callee, seen)
        return found

    def ignored(self):
        for function in self.functions:
            attrs = function[6]
            if re.search(r"#\[ignore\b", attrs) and re.search(r"#\[(?:tokio::)?test\b", attrs):
                yield Ignored(
                    self.name, "::".join((*function[4], function[1])), function[5],
                    frozenset(self.env(function)),
                )


def function_env(source, name):
    """Variables an ignored test in a library or binary module tree reads."""
    source = Path(source)
    target = Target(source.parent, source.stem, mod_rs=source.name in ("mod.rs", "lib.rs", "main.rs"))
    (test,) = [item for item in target.ignored() if item.path.rsplit("::", 1)[-1] == name]
    return test


def ignored_tests(tests_dir):
    tests_dir = Path(tests_dir)
    for path in sorted(tests_dir.glob("*.rs")):
        yield from Target(tests_dir, path.stem).ignored()
