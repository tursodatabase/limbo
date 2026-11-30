#!/usr/bin/env python3
"""List Rust functions that nothing calls, or that only tests call.

rustc's `dead_code` lint does not report unused `pub` items of a library, and
turso_core makes most of its modules public. This script reads a SCIP index
made by `rust-analyzer scip . --output turso.scip` and lists each function
under the given path prefixes that has no references (UNUSED) or only
references from test code (TEST_ONLY). It then searches the source text for
each candidate's name, because the index misses calls in macro_rules bodies
and in code for other platforms; a candidate whose name appears as a call
outside test code is marked "check" and left out of issues.

With --issues it opens or updates one GitHub issue per area through `gh`, for
Autofixer to delete the functions. .github/workflows/dead-code-scan.yml runs
it every night. Python 3 standard library only.

Examples:
  scripts/dead-code-scan.py turso.scip --prefix core/mvcc/ --format tsv
  scripts/dead-code-scan.py turso.scip --format markdown --area core/vdbe/
  scripts/dead-code-scan.py turso.scip --issues --dry-run
"""
import argparse
import datetime
import json
import os
import re
import subprocess
import sys
from collections import defaultdict

# Each area gets its own issue. A function belongs to the area with the
# longest matching prefix, so "core/" means the rest of core.
DEFAULT_AREAS = [
    "core/mvcc/",
    "core/storage/",
    "core/translate/",
    "core/vdbe/",
    "core/",
    "sqlite/parser/",
    "postgres/",
    "sync/engine/",
]

KEEP_FILE = "scripts/dead-code-scan-keep.list"
ISSUE_LABELS = ["dead-code", "autofixer: fix-requested"]
MARKER = "<!-- dead-code-scan area={} -->"

# Files whose code counts as test code.
TEST_PATH = re.compile(
    r"(^|/)(tests?|testing|benches|fuzz|simulator|perf|examples)(/|$)"
    r"|(^|/)tests?\.rs$|_tests?\.rs$|(^|/)build\.rs$"
)
# Attributes after which the next item is test code. A use under
# `cfg(any(test, x))` is not a test use: that code also builds with `x`, for
# example `injected_yields`. But a function defined under it is a test helper
# on purpose, so the scan does not report it (TEST_GATE).
TEST_ATTR = re.compile(r"#\[(?:\w+::)*test\b|#\[cfg\((?![^\]]*\b(?:not|any)\s*\()[^\]]*\btest\b")
TEST_GATE = re.compile(r"#\[(?:\w+::)*test\b|#\[cfg\((?![^\]]*\bnot\s*\()[^\]]*\btest\b")
# Attributes that make a function callable from outside Rust or by a macro.
EXPORT_ATTR = re.compile(
    r"#\[(?:unsafe\()?(?:no_mangle|export_name|napi|pyfunction|pyo3|wasm_bindgen|uniffi|"
    r"proc_macro|bench|ctor|turso_macros|tokio::main)|\bextern\s+\"C\""
)
# Comments, strings and char literals, replaced by spaces before the text is searched.
LITERALS = re.compile(
    r"//[^\n]*|/\*[\s\S]*?\*/|\bb?r(#*)\"[\s\S]*?\"\1"
    r"|\bb?\"(?:\\[\s\S]|[^\"\\])*\"|\"(?:\\[\s\S]|[^\"\\])*\""
    r"|b?'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F]+\}|.)|[^'\\\n])'"
)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("index", help="SCIP index from `rust-analyzer scip`")
    ap.add_argument("--root", default=".", help="repository root (default: .)")
    ap.add_argument("--prefix", action="append", default=[],
                    help="scan functions under this path; repeatable; each prefix is an area")
    ap.add_argument("--area", action="append", default=[],
                    help="area prefix, one issue each; repeatable (default: %s)" % " ".join(DEFAULT_AREAS))
    ap.add_argument("--format", choices=["summary", "tsv", "markdown"], default="summary")
    ap.add_argument("--output", help="write to this file instead of stdout")
    ap.add_argument("--all", action="store_true", help="also list candidates marked check")
    ap.add_argument("--issues", action="store_true", help="open or update one GitHub issue per area")
    ap.add_argument("--dry-run", action="store_true", help="with --issues, print the gh commands instead")
    ap.add_argument("--max-new-issues", type=int, default=3)
    ap.add_argument("--max-listed", type=int, default=60, help="candidates listed in one issue")
    args = ap.parse_args()

    areas = list(dict.fromkeys(args.area or args.prefix or DEFAULT_AREAS))
    root = args.root
    sources = Sources(root)
    defs, refs = read_index(args.index)
    found = find_candidates(defs, refs, areas, sources)
    keep = read_keep_file(os.path.join(root, KEEP_FILE))
    found = [c for c in found if c["name"] not in keep]
    check_text_uses(found, sources)
    found.sort(key=lambda c: (c["area"], c["status"], c["path"], c["line"]))

    shown = found if args.all else [c for c in found if c["check"] == "ok"]
    by_area = defaultdict(list)
    for c in shown:
        by_area[c["area"]].append(c)

    if args.issues:
        sync_issues(by_area, areas, args)
        return
    out = open(args.output, "w") if args.output else sys.stdout
    if args.format == "tsv":
        out.write("area\tstatus\tcheck\tlocation\tfunction\n")
        for c in shown:
            out.write(f"{c['area']}\t{c['status']}\t{c['check']}\t{c['path']}:{c['line'] + 1}\t{c['name']}\n")
    elif args.format == "markdown":
        for area in areas:
            if by_area[area]:
                out.write(issue_body(area, by_area[area], args.max_listed) + "\n")
    else:
        print_summary(out, found, areas)


class Sources:
    """Reads repository files once and answers questions about their text."""

    def __init__(self, root):
        self.root = root
        self.text = {}
        self.masked = {}
        self.test_ranges = {}
        self.gated_ranges = {}
        self.test_files = set()
        self.rust_files = git_rust_files(root)
        for path in self.rust_files:
            self.load(path)
        for path in self.rust_files:
            self.mark_test_module_files(path)

    def load(self, path):
        try:
            with open(os.path.join(self.root, path), errors="replace") as f:
                text = f.read()
        except OSError:
            text = ""
        self.text[path] = text
        self.masked[path] = mask_literals(text)
        self.test_ranges[path] = attribute_ranges(self.masked[path], TEST_ATTR)
        self.gated_ranges[path] = attribute_ranges(self.masked[path], TEST_GATE)

    def lines(self, path):
        if path not in self.text:
            self.load(path)
        return self.text[path].split("\n")

    def is_test(self, path, line):
        """Whether 0-based `line` of `path` is test code."""
        if TEST_PATH.search(path) or path in self.test_files:
            return True
        if path not in self.text:
            self.load(path)
        return any(a <= line <= b for a, b in self.test_ranges[path])

    def is_generated(self, path):
        """Whether `path` says in its first lines that a program wrote it."""
        return "@generated" in "\n".join(self.lines(path)[:5])

    def is_test_gated(self, path, line):
        """Whether 0-based `line` of `path` is test code or under a `cfg` that names `test`."""
        return self.is_test(path, line) or any(a <= line <= b for a, b in self.gated_ranges[path])

    def mark_test_module_files(self, path):
        """Records files that `#[cfg(test)] mod name;` in `path` loads."""
        masked = self.masked[path]
        for m in re.finditer(r"(#\[[^\]]*\]\s*)+(pub(\([^)]*\))?\s+)?mod\s+(\w+)\s*;", masked):
            if not TEST_ATTR.search(m.group(0)):
                continue
            base = os.path.dirname(path)
            stem = os.path.basename(path)[:-3]
            if stem not in ("lib", "main", "mod"):
                base = os.path.join(base, stem)
            name = m.group(4)
            self.test_files.add(os.path.join(base, name + ".rs"))
            self.test_files.update(p for p in self.rust_files if p.startswith(os.path.join(base, name) + "/"))


def git_rust_files(root):
    out = subprocess.run(["git", "-C", root, "ls-files", "*.rs"], capture_output=True, text=True, check=True)
    return out.stdout.split()


def mask_literals(text):
    """Replaces comments, strings and char literals with spaces, keeping newlines."""
    return LITERALS.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), text)


def attribute_ranges(masked, attribute):
    """0-based line ranges of the items that follow a match of `attribute`."""
    ranges = []
    for m in attribute.finditer(masked):
        start = masked.rfind("\n", 0, m.start()) + 1
        attr = m.group(0)
        depth = attr.count("[") + attr.count("(") - attr.count("]") - attr.count(")")
        end = item_end(masked, m.end(), depth)
        if end is not None:
            ranges.append((masked.count("\n", 0, start), masked.count("\n", 0, end)))
    return ranges


def item_end(masked, pos, depth):
    """Offset of the `}`, `;` or `,` that ends the item, field or statement after the attribute.

    `pos` is inside the attribute, `depth` brackets deep.
    """
    i = pos
    n = len(masked)
    closed_generic = False
    while i < n:
        ch = masked[i]
        # rustfmt puts spaces around comparisons and shifts, not around
        # generic brackets; `>>` closes two generics only after a generic.
        if ch in "([" or (ch == "<" and masked[i - 1] not in " <"):
            depth += 1
        elif ch in ")]":
            depth -= 1
        elif ch == ">" and (masked[i - 1] not in " -=>" or masked[i - 1] == ">" and closed_generic):
            depth -= 1
            closed_generic = True
            i += 1
            continue
        elif depth == 0 and ch in ";,":
            return i
        elif depth == 0 and ch == "}":
            return i - 1  # A field or expression at the end of its parent.
        elif depth == 0 and ch == "{":
            break
        closed_generic = False
        i += 1
    if i >= n:
        return None
    depth = 0
    while i < n:
        ch = masked[i]
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return None


def read_index(path):
    """Returns ({symbol: (path, line)}, {symbol: [(path, line)]}) from a SCIP index."""
    with open(path, "rb") as f:
        data = f.read()
    defs = {}
    refs = defaultdict(list)
    for field, document in fields(data):
        if field != 2:  # Index.documents
            continue
        doc_path = None
        occurrences = []
        for g, v in fields(document):
            if g == 1:  # Document.relative_path
                doc_path = v.decode()
            elif g == 2:  # Document.occurrences
                occurrences.append(v)
        for occurrence in occurrences:
            line, symbol, roles = None, None, 0
            for g, v in fields(occurrence):
                if g == 1:  # Occurrence.range, packed [line, col, (line,) col]
                    line = varint(v, 0)[0]
                elif g == 2:
                    symbol = v.decode()
                elif g == 3:
                    roles = v
            if not symbol or symbol.startswith("local ") or line is None:
                continue
            if roles & 1:  # SymbolRole.Definition
                defs.setdefault(symbol, (doc_path, line))
            else:
                refs[symbol].append((doc_path, line))
    return defs, refs


def fields(buf):
    """Yields (field number, value) for each field of a protobuf message."""
    i, end = 0, len(buf)
    while i < end:
        key, i = varint(buf, i)
        wire = key & 7
        if wire == 0:
            v, i = varint(buf, i)
            yield key >> 3, v
        elif wire == 2:
            n, i = varint(buf, i)
            yield key >> 3, buf[i:i + n]
            i += n
        elif wire == 1:
            i += 8
        elif wire == 5:
            i += 4
        else:
            raise ValueError(f"unsupported protobuf wire type {wire}")


def varint(buf, i):
    result = shift = 0
    while True:
        b = buf[i]
        i += 1
        result |= (b & 0x7F) << shift
        if b < 0x80:
            return result, i
        shift += 7


def find_candidates(defs, refs, areas, sources):
    found = []
    longest_first = sorted(areas, key=len, reverse=True)
    for symbol, (path, line) in defs.items():
        if not symbol.endswith(")."):
            continue
        area = next((a for a in longest_first if path.startswith(a)), None)
        if area is None or sources.is_test_gated(path, line) or sources.is_generated(path):
            continue
        descriptor = symbol.split(" ", 4)[-1]
        # Trait methods and their impls are called through dispatch that the
        # index does not always link to the definition.
        if is_trait_method(descriptor):
            continue
        bare = re.sub(r"\(\)\.$", "", descriptor)
        bare = re.split(r"[/#\]]", bare)[-1]
        # Helpers named for tests are test-only on purpose.
        if bare == "main" or bare.startswith("test_") or re.search(r"for_test(ing)?$", bare):
            continue
        if not is_plain_definition(sources, path, line, bare):
            continue
        uses = [r for r in refs.get(symbol, []) if r != (path, line)]
        if not uses:
            status = "UNUSED"
        elif all(sources.is_test(p, l) for p, l in uses):
            status = "TEST_ONLY"
        else:
            continue
        found.append({"area": area, "status": status, "check": "ok", "path": path, "line": line,
                      "bare": bare, "name": qualified_name(symbol)})
    return found


def is_trait_method(descriptor):
    """Whether a SCIP descriptor names a trait method or a method of a trait impl."""
    m = re.search(r"impl#((?:\[(?:`[^`]*`|[^\]`])*\])+)[^/#\[]*\(\)\.$", descriptor)
    if m:
        return len(re.findall(r"\[(?:`[^`]*`|[^\]`])*\]", m.group(1))) > 1
    # `Trait#method().` without `impl#` is a method declared in a trait.
    return bool(re.search(r"#\w+\(\)\.$", descriptor))


def is_plain_definition(sources, path, line, bare):
    """Whether `fn bare` is written at `line`, without an attribute that exports it."""
    lines = sources.lines(path)
    if line >= len(lines) or not re.search(r"\bfn\s+" + re.escape(bare) + r"\b", lines[line]):
        return False  # Generated by a macro.
    if EXPORT_ATTR.search(lines[line]):
        return False
    i = line - 1
    while i >= 0 and re.match(r"\s*(#|///|//!|\)|\]|[\w\s=\",()]*\)\]\s*$)", lines[i]):
        if EXPORT_ATTR.search(lines[i]):
            return False
        i -= 1
    return True


def qualified_name(symbol):
    """`turso_core::mvcc::Foo::bar` for the SCIP symbol of `Foo::bar` in turso_core's mvcc module."""
    parts = symbol.split(" ", 4)
    crate, descriptor = parts[2], parts[-1]
    descriptor = re.sub(r"\(\)\.$", "", descriptor)
    descriptor = re.sub(r"impl#\[`?(.*?)`?\]", r"\1::", descriptor)
    descriptor = descriptor.replace("/", "::").replace("#", "::")
    return f"{crate}::{descriptor}"


def read_keep_file(path):
    """Names listed in the keep file, which the scan never reports."""
    keep = set()
    try:
        with open(path) as f:
            for line in f:
                name = line.split("#", 1)[0].strip()
                if name:
                    keep.add(name)
    except OSError:
        pass
    return keep


def check_text_uses(found, sources):
    """Marks candidates whose name the source text uses where the index saw no use.

    The index misses calls in macro_rules bodies and in code that is compiled
    only on other platforms. A use outside test code marks the candidate
    "check". A use only in test code turns UNUSED into TEST_ONLY.
    """
    by_name = defaultdict(list)
    for c in found:
        by_name[c["bare"]].append(c)
    word = re.compile(r"[A-Za-z_]\w*")
    hits = defaultdict(lambda: [0, 0])  # name -> [uses outside tests, uses in tests]
    for path in sources.rust_files:
        masked = sources.masked[path]
        for m in word.finditer(masked):
            name = m.group(0)
            if name not in by_name or not is_use(masked, m.start(), m.end()):
                continue
            line = masked.count("\n", 0, m.start())
            if any(c["path"] == path and c["line"] == line for c in by_name[name]):
                continue
            hits[name][1 if sources.is_test(path, line) else 0] += 1
    for name, cs in by_name.items():
        outside, in_tests = hits[name]
        for c in cs:
            # Another candidate of the same name may own the use; both stay unsure.
            if outside or len(cs) > 1:
                c["check"] = "check"
            elif in_tests and c["status"] == "UNUSED":
                c["status"] = "TEST_ONLY"


def is_use(masked, start, end):
    """Whether the name at masked[start:end] is a call, a path to a function, or an argument.

    A bare argument counts because a macro can be handed a method name to call,
    as in `define_cipher!(Aes, 32, as_256)`.
    """
    before = masked[max(0, start - 40):start].rstrip()
    after = masked[end:end + 60].lstrip()
    if re.search(r"\b(fn|struct|enum|mod|trait|type|let|const|static)$", before):
        return False
    called = after.startswith("(") or re.match(r"::\s*<", after)
    if before.endswith("::"):
        return not after.startswith("::") or bool(re.match(r"::\s*<", after))
    if before.endswith("."):
        return bool(called)
    if before.endswith(("(", ",")) and after.startswith((",", ")")):
        return True
    return bool(called) and not before.endswith("!")


def print_summary(out, found, areas):
    out.write(f"{'area':20} {'UNUSED':>7} {'TEST_ONLY':>10} {'check':>6}\n")
    for area in areas:
        cs = [c for c in found if c["area"] == area]
        ok = [c for c in cs if c["check"] == "ok"]
        out.write(f"{area:20} {sum(c['status'] == 'UNUSED' for c in ok):7} "
                  f"{sum(c['status'] == 'TEST_ONLY' for c in ok):10} {len(cs) - len(ok):6}\n")


def issue_title(area):
    return f"Delete unused functions in {area}"


def issue_body(area, cands, max_listed):
    listed = cands[:max_listed]
    rows = "\n".join(f"| {c['status']} | `{c['path']}:{c['line'] + 1}` | `{c['name']}` |" for c in listed)
    more = ""
    if len(cands) > len(listed):
        more = f"\n{len(cands) - len(listed)} more are not listed. The next scan lists them after this issue is closed.\n"
    sha = os.environ.get("GITHUB_SHA", "")[:10] or "local"
    today = datetime.date.today().isoformat()
    return f"""{MARKER.format(area)}
A nightly scan found functions under `{area}` that nothing in the workspace calls (UNUSED), or that only tests call (TEST_ONLY). rustc's `dead_code` lint does not report them because they are `pub` items of a library crate.

## The change

One pull request that deletes the candidates below that nothing uses. This is a refactor: behavior must not change. The oracle is `main`: `cargo test`, the .sqltest suites (`make -C sqlite/conformance run-rust`) and `cargo clippy --workspace --all-features --all-targets -- --deny=warnings` give the same results before and after the change.

## Rules

- Before deleting a candidate, search for its name with `git grep -n -w <name>` across the whole repository, not only this crate. Delete only what nothing uses.
- UNUSED: delete it when the search finds no caller.
- TEST_ONLY: delete it together with the tests that exist only to test it. Keep it when those tests give coverage that no other test gives, for example when they check behavior that production code reaches through another path.
- When a deletion leaves another function, field, import or type unused, delete that too.
- When you keep a candidate, add its name from the table to `{KEEP_FILE}` with a one-line reason, so the scan stops listing it.
- Change only this area. Make one pull request for this issue.

## Callers the scan cannot see

The scan reads a rust-analyzer index built on Linux with all cargo features, and also searches the source text for each name. It can still miss these callers, so check for them:

- calls built by macros, for example a name pasted with `concat_idents` or `paste`
- code compiled only on Windows or macOS, or only with a `cfg` that is not a cargo feature
- calls through a trait, a function pointer or a closure
- functions named in an attribute string, such as `#[serde(with = "module")]`
- callers in other languages (the C, JavaScript, Python, Java, Go and .NET bindings) and in other repositories that depend on the published `turso_core` API, such as items re-exported in `core/lib.rs`

## Candidates ({len(cands)})

| Status | Location | Function |
|---|---|---|
{rows}
{more}
Found by `scripts/dead-code-scan.py` in `.github/workflows/dead-code-scan.yml` on {today} at commit {sha}.
"""


def sync_issues(by_area, areas, args):
    existing = find_open_issues(areas, args.dry_run)
    opened = 0
    for area in areas:
        cands = by_area.get(area)
        if not cands:
            print(f"{area}: no candidates")
            continue
        body = issue_body(area, cands, args.max_listed)
        issue = existing.get(area)
        if issue:
            if same_except_footer(issue["body"], body):
                print(f"{area}: issue #{issue['number']} is up to date")
                continue
            print(f"{area}: updating issue #{issue['number']} ({len(cands)} candidates)")
            run_gh(["issue", "edit", str(issue["number"]), "--body-file", "-"], body, args.dry_run)
        elif opened < args.max_new_issues:
            opened += 1
            print(f"{area}: opening an issue ({len(cands)} candidates)")
            cmd = ["issue", "create", "--title", issue_title(area), "--body-file", "-"]
            for label in ISSUE_LABELS:
                cmd += ["--label", label]
            run_gh(cmd, body, args.dry_run)
        else:
            print(f"{area}: {len(cands)} candidates, not opened: {args.max_new_issues} issues opened in this run")


def find_open_issues(areas, dry_run):
    """{area: issue} for the open issues that earlier scans opened."""
    try:
        out = gh(["issue", "list", "--state", "open", "--label", ISSUE_LABELS[0], "--limit", "200",
                  "--json", "number,title,body"], capture=True)
    except (OSError, subprocess.CalledProcessError):
        if not dry_run:
            raise
        print("could not list the open issues; the dry run assumes there are none")
        return {}
    existing = {}
    for issue in json.loads(out):
        for area in areas:
            if MARKER.format(area) in issue["body"] or issue["title"] == issue_title(area):
                existing.setdefault(area, issue)
    return existing


def same_except_footer(a, b):
    strip = lambda s: re.sub(r"^Found by .*$", "", s.replace("\r\n", "\n"), flags=re.M).strip()
    return strip(a) == strip(b)


def run_gh(cmd, body, dry_run):
    if dry_run:
        print("+ gh " + " ".join(f"'{a}'" if " " in a else a for a in cmd))
        print(body)
        return
    gh(cmd, stdin=body)


def gh(cmd, stdin=None, capture=False):
    return subprocess.run(["gh"] + cmd, input=stdin, text=True, check=True,
                          stdout=subprocess.PIPE if capture else None).stdout


if __name__ == "__main__":
    main()
