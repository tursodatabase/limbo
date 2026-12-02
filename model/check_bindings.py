#!/usr/bin/env python3
"""Check that the Quint models still match the Rust code they describe.

A model file binds an action to Rust functions with comment lines of this form:

    // @code core/storage/wal.rs WalFile::sync

A model file can also mark Rust code that the model does not describe:

    // @opaque Pager::maybe_allocate_page1 PageCache

The search does not go into a function with one of these names, or into a
method of a type with one of these names. The model assumes that this code
is correct, so a change in it does not make the check fail.

The script compiles turso_core to MIR (rustc -Zunpretty=mir), starts at each
bound function, and follows the calls in the MIR to find every function of
the crate that the bound function can reach. It hashes the MIR of each
function and compares the hashes with model/bindings.lock.

When a function changes, its hash changes and the script fails. It names the
function and the model bindings that reach it. Then a person reads the
change, updates the model if necessary, and runs the script with --update.

Usage:
    model/check_bindings.py                 # check, exit 1 on a mismatch
    model/check_bindings.py --update        # write model/bindings.lock
    model/check_bindings.py --docker        # compile in Docker (macOS, arm64 hosts)
    model/check_bindings.py --mir FILE      # use a MIR dump, do not compile

The MIR is for x86_64-unknown-linux-gnu only. On another host, use --docker.
"""

import argparse
import hashlib
import os
import pathlib
import re
import subprocess
import sys
from collections import defaultdict

ROOT = pathlib.Path(__file__).resolve().parent.parent
MODEL_DIR = ROOT / "model"
LOCK = MODEL_DIR / "bindings.lock"
BINDING = re.compile(r"^\s*//\s*@code\s+(\S+)\s+(\S+)\s*$")
IMPL_AT = re.compile(r"<impl at ([^:>]+):(\d+):\d+: \d+:\d+>")
SPAN = re.compile(r"(\.rs):\d+:\d+: \d+:\d+")
# Paths into the cargo registry differ between machines; keep only `crate-version/...`.
REGISTRY = re.compile(r"[^\s{@<>]*/registry/src/[^/]+/")


# The MIR depends on cfg(target_*), so the lock is for one target only.
TARGET = "x86_64-unknown-linux-gnu"
DOCKER_IMAGE = "rust:1.88-bookworm"


def dump_command(root: str) -> list[str]:
    return [
        "cargo", "rustc", "--manifest-path", f"{root}/Cargo.toml", "-p", "turso_core", "--lib",
        "--profile", "check", "--target", TARGET, "--", "-Zunpretty=mir",
    ]  # fmt: skip


def dump_mir(docker: bool) -> str:
    # sccache cannot store -Zunpretty output, so the wrapper is off.
    env = {"RUSTC_BOOTSTRAP": "1", "RUSTC_WRAPPER": "", "CARGO_TARGET_DIR": "target/mir-check"}
    if not docker:
        cmd = dump_command(str(ROOT))
        env = {**os.environ, **env, "CARGO_TARGET_DIR": str(ROOT / env["CARGO_TARGET_DIR"])}
        return run(cmd, env)
    # On a host that is not x86_64 Linux, compile in a container with a cross C compiler for the build scripts.
    setup = (
        "apt-get update -qq >/dev/null && apt-get install -y -qq gcc-x86-64-linux-gnu libc6-dev-amd64-cross >/dev/null "
        f"&& rustup target add {TARGET} >/dev/null 2>&1 && "
    )
    cc = "CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc AR_x86_64_unknown_linux_gnu=x86_64-linux-gnu-ar"
    envs = " ".join(f"{k}={v}" for k, v in env.items())
    inner = setup + f"{cc} {envs} CARGO_TARGET_DIR=/src/{env['CARGO_TARGET_DIR']}-docker " + " ".join(dump_command("/src"))
    cmd = ["docker", "run", "--rm", "-v", f"{ROOT}:/src", "-v", "turso-mir-cargo:/usr/local/cargo/registry", "-w", "/src", DOCKER_IMAGE, "sh", "-c", inner]
    return run(cmd, None)


def run(cmd: list[str], env) -> str:
    r = subprocess.run(cmd, env=env, capture_output=True, text=True)
    if r.returncode != 0:
        sys.stderr.write(r.stderr[-4000:])
        sys.exit(f"MIR dump failed with exit code {r.returncode}")
    return r.stdout


def split_bodies(mir: str) -> dict[str, list[str]]:
    """Returns the text of each `fn` body, keyed by the path in its header."""
    bodies, cur = {}, None
    for line in mir.splitlines():
        if cur is None:
            if line.startswith("fn "):
                path = header_path(line[3:])
                cur = bodies.setdefault(path, [])
                cur.append(line)
        else:
            cur.append(line)
            if line == "}":
                cur = None
    return bodies


def header_path(s: str) -> str:
    """Returns the text before the `(` that opens the parameter list."""
    depth = 0
    for i, c in enumerate(s):
        if c == "<":
            depth += 1
        elif c == ">":
            depth -= 1
        elif c == "(" and depth == 0:
            return s[:i]
    return s


def strip_generics(s: str) -> str:
    """Removes `::<...>` and `Trait<...>` generic arguments."""
    out, depth, i = [], 0, 0
    while i < len(s):
        if s.startswith("::<", i) and depth == 0 or (depth > 0 and s[i] == "<"):
            depth, i = depth + 1, i + (3 if depth == 0 else 1)
            continue
        if depth > 0:
            depth -= s[i] == ">"
            i += 1
            continue
        out.append(s[i])
        i += 1
    return re.sub(r"(\w)<[^<>]*(?:<[^<>]*>[^<>]*)*>", r"\1", "".join(out))


def last(seg: str) -> str:
    seg = seg.strip()
    if seg.startswith("dyn "):
        return "dyn " + last(seg[4:])
    seg = seg.lstrip("&*").replace("mut ", "")
    return seg.rsplit("::", 1)[-1]


IMPL_HEAD = re.compile(r"\bimpl\b\s*(?:<.*?>)?\s*(?:(?P<tr>[\w:]+)(?:<.*?>)?\s+for\s+)?(?P<ty>[\w:]+)")


class Names:
    """Gives each MIR body a canonical name: `Type::m`, `<Type as Trait>::m` or `module::f`."""

    def __init__(self):
        self.src = {}

    def impl_key(self, file: str, line: int) -> str:
        if not (ROOT / file).is_file():
            # A macro of another crate made this impl. Cargo.lock pins that source, so its line is stable.
            return f"<impl {REGISTRY.sub('', file)}:{line}>"
        if file not in self.src:
            self.src[file] = (ROOT / file).read_text().splitlines()
        text = " ".join(self.src[file][line - 1 : line + 2])
        m = IMPL_HEAD.search(text) if re.match(r"\s*(?:unsafe\s+)?impl\b", text) else None
        if not m:
            # A derive or a macro made this impl. Name it by the type that follows.
            rest = " ".join(self.src[file][line - 1 : line + 20])
            t = re.search(r"\b(?:struct|enum|union)\s+(\w+)", rest)
            return f"<{t.group(1)} as derive>" if t else f"<impl {file}:{line}>"
        ty = last(m.group("ty"))
        return f"<{ty} as {last(m.group('tr'))}>" if m.group("tr") else ty

    def canonical(self, path: str) -> str:
        m = IMPL_AT.search(path)
        if m:
            path = path[m.start() :]  # drop the module path before the first impl
        return IMPL_AT.sub(lambda m: self.impl_key(m.group(1), int(m.group(2))), path)


def canon_call(path: str) -> str:
    path = strip_generics(path.strip())
    m = re.match(r"<(.+?) as (.+?)>(::.*)$", path)
    if m:
        return f"<{last(m.group(1))} as {last(m.group(2))}>{m.group(3)}"
    return path


CALL = re.compile(r"^\s+(?:_\d+ = )?(?:const )?(.+?)\(.*\) -> ")


LOCAL = re.compile(r"^\s+let (?:mut )?(_\d+): (.+);$")
DROP = re.compile(r"^\s+drop\((.+)\) -> \[")


def calls(body: list[str]) -> set[str]:
    out = set()
    for line in body[1:]:
        if DROP.match(line):
            continue
        m = CALL.match(line)
        if m and not m.group(1).startswith(("move ", "copy ")):
            out.add(canon_call(header_path(m.group(1)) if "(" in m.group(1) else m.group(1)))
    return out


def dropped_types(body: list[str]) -> set[str]:
    """Returns the names of the types in the locals that a `drop(_N)` step drops.

    The drop glue of a local can run the Drop impl of each type in its type,
    for example of T in Arc<Mutex<T>>. The search does not follow the fields
    of a struct.
    """
    types = {m.group(1): m.group(2) for m in map(LOCAL.match, body) if m}
    out = set()
    for line in body:
        m = DROP.match(line)
        if not m:
            continue
        place = m.group(1)
        # A local `_N`, or a projection `((...).0: T)` that names its type last.
        ty = types.get(place) if re.fullmatch(r"_\d+", place) else place.rsplit(": ", 1)[-1]
        if ty:
            out |= set(re.findall(r"\w+", ty))
    return out


def normalize(body: list[str], names: Names) -> str:
    out = []
    for line in body:
        s = line.strip()
        if not s or s.startswith(("debug ", "scope ", "StorageLive", "StorageDead")):
            continue
        s = IMPL_AT.sub(lambda m: names.impl_key(m.group(1), int(m.group(2))), s)
        s = SPAN.sub(r"\1", s)
        s = REGISTRY.sub("", s)
        s = re.sub(r"\balloc\d+", "alloc", s)
        out.append(s)
    return "\n".join(out)


class Graph:
    def __init__(self, mir: str):
        names = Names()
        self.bodies = {}
        for path, body in split_bodies(mir).items():
            self.bodies[names.canonical(path)] = body
        self.text = {k: normalize(v, names) for k, v in self.bodies.items()}
        self.by_suffix = defaultdict(set)
        self.by_trait_method = defaultdict(set)
        self.children = defaultdict(set)
        self.drop_impls = defaultdict(set)
        for k in self.bodies:
            segs = split_path(k)
            for i in range(len(segs)):
                self.by_suffix["::".join(segs[i:])].add(k)
            m = re.match(r"<.+? as (.+?)>::(\w+)$", k)
            if m:
                self.by_trait_method[(m.group(1), m.group(2))].add(k)
            m = re.match(r"<(\w+) as Drop>::drop$", k)
            if m:
                self.drop_impls[m.group(1)].add(k)
            if "::{closure#" in k:
                self.children[k.rsplit("::{closure#", 1)[0]].add(k)

    def resolve(self, call: str) -> set[str]:
        if call in self.bodies:
            return {call}
        m = re.match(r"<(.+?) as (.+?)>::(\w+)$", call)
        if m:
            ty = m.group(1)
            if ty.startswith("dyn ") or re.fullmatch(r"[A-Z]\w?", ty):
                return set(self.by_trait_method.get((m.group(2), m.group(3)), ()))
            return set()
        return set(self.by_suffix.get(call, ()))

    def closure(self, root: str, opaque: set[str] = frozenset()) -> set[str]:
        seen, todo = set(), [root]
        while todo:
            k = todo.pop()
            if k in seen or (k != root and self.is_opaque(k, opaque)):
                continue
            seen.add(k)
            todo += self.children.get(k, ())
            for c in calls(self.bodies[k]):
                todo += self.resolve(c)
            for ty in dropped_types(self.bodies[k]):
                todo += self.drop_impls.get(ty, ())
        return seen

    @staticmethod
    def is_opaque(k: str, opaque: set[str]) -> bool:
        base = k.split("::{closure#", 1)[0]
        m = re.match(r"<(\w+) as ", base) or re.match(r"(\w+)::", base)
        return base in opaque or bool(m and m.group(1) in opaque)

    def root(self, symbol: str) -> str:
        found = self.resolve(symbol)
        if not found and "::" in symbol:
            ty, m = symbol.rsplit("::", 1)
            found = {k for k in self.bodies if re.fullmatch(rf"<{re.escape(ty)} as \w+>::{re.escape(m)}", k)}
        if len(found) != 1:
            raise LookupError(f"{symbol}: found {len(found)} MIR bodies, need 1: {sorted(found)[:5]}")
        return found.pop()


def split_path(k: str) -> list[str]:
    segs, depth, cur = [], 0, ""
    i = 0
    while i < len(k):
        if k[i] == "<":
            depth += 1
        elif k[i] == ">":
            depth -= 1
        if depth == 0 and k.startswith("::", i):
            segs.append(cur)
            cur, i = "", i + 2
            continue
        cur += k[i]
        i += 1
    return segs + [cur]


OPAQUE = re.compile(r"^\s*//\s*@opaque\s+(.+?)\s*$")


def read_opaque() -> set[str]:
    out = set()
    for model in sorted(MODEL_DIR.rglob("*.qnt")):
        for line in model.read_text().splitlines():
            m = OPAQUE.match(line)
            if m:
                out |= set(m.group(1).split())
    return out


def read_bindings() -> list[tuple[str, str, str]]:
    out = []
    for model in sorted(MODEL_DIR.rglob("*.qnt")):
        for lineno, line in enumerate(model.read_text().splitlines(), 1):
            m = BINDING.match(line)
            if m:
                out.append((f"{model.relative_to(ROOT)}:{lineno}", m.group(1), m.group(2)))
    return out


def digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:12]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--update", action="store_true")
    ap.add_argument("--mir", help="read this MIR dump instead of compiling")
    ap.add_argument("--dump", help="write the MIR dump to this file")
    ap.add_argument("--docker", action="store_true", help=f"compile in {DOCKER_IMAGE}, for hosts that are not x86_64 Linux")
    args = ap.parse_args()

    mir = pathlib.Path(args.mir).read_text() if args.mir else dump_mir(args.docker)
    if args.dump:
        pathlib.Path(args.dump).write_text(mir)
    graph = Graph(mir)
    opaque = read_opaque()
    reached_by = defaultdict(set)
    errors = 0
    for where, _file, symbol in read_bindings():
        try:
            root = graph.root(symbol)
        except LookupError as e:
            print(f"{where}: ERROR {e}")
            errors += 1
            continue
        for k in graph.closure(root, opaque):
            reached_by[k].add(symbol)
    current = {k: digest(graph.text[k]) for k in reached_by}

    if args.update:
        LOCK.write_text(
            "# Generated by model/check_bindings.py --update. One line per function\n"
            "# that a model binding reaches: MIR hash, then the function.\n"
            + "".join(f"{h} {k}\n" for k, h in sorted(current.items()))
        )
        print(f"wrote {LOCK.relative_to(ROOT)}: {len(current)} functions")
        return 1 if errors else 0

    locked = {}
    for line in LOCK.read_text().splitlines():
        if line and not line.startswith("#"):
            h, k = line.split(" ", 1)
            locked[k] = h
    changed = sorted(k for k in current if locked.get(k) != current[k])
    removed = sorted(k for k in locked if k not in current)
    for k in changed:
        what = "new" if k not in locked else "changed"
        print(f"{what}: {k}  (reached from {', '.join(sorted(reached_by[k]))})")
    for k in removed:
        print(f"no longer reached: {k}")
    if changed or removed:
        print(f"{len(changed) + len(removed)} function(s) differ. Check the model, then run {sys.argv[0]} --update.")
    return 1 if (changed or removed or errors) else 0


if __name__ == "__main__":
    sys.exit(main())
