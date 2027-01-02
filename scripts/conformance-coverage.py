#!/usr/bin/env python3
"""Fail when a connector declares a capability its conformance test does not prove (#878).

The required-assertion table lives in `faucet_conformance::required` (RFC 0013).
This script reads it, with every built-in connector's kind-level capabilities,
from the committed snapshot `crates/conformance/declared-capabilities.json`
(kept fresh by `cli/tests/declared_capabilities.rs`). It then reads each connector crate's `src/` for the
declarations a descriptor does not carry (trait-method overrides, a buffering
`flush`, a declared `BatchAtomicity`) and its conformance tests for assertion
calls: the crate's `tests/conformance.rs`, plus
`crates/interop-tests/tests/<kind>_conformance.rs` /
`<kind>_<role>_conformance.rs` for checks that need a second connector (a sink
counted back through its source).

A requirement applies to a connector when any of its triggers holds:
  always                 every connector of the role
  capability <field>     the kind-level `Capabilities` flag is on
  write_mode <mode>      the kind-level write modes include <mode>
  overrides <method>     the crate's non-test `src/` defines `fn <method>`
  buffered_flush         the crate defines an `async fn flush` whose body is
                         more than `Ok(())`, or uses `faucet_common_file::delegate_sink!`
  declares <variant>     the crate's non-test `src/` names `BatchAtomicity::<variant>`
  driver                 the crate is built on a family driver (RFC 0014): its
                         non-test `src/` holds a `DriverSink<` or implements
                         `SinkDriver`, `SqlDriver`, `MessageDriver` or `HttpDriver`
and is met when the Rust evidence helper finds an assertion in an enabled,
non-ignored test for the x86_64 Linux Coverage integration profile. Cargo
metadata supplies each test target's own feature namespace and required features.
The kind-level snapshot and evidence both cover --all-features. Evidence from
a feature-gated assertion applies only within that full profile. Slim builds
would need their own capability snapshot and test profile. The extractor
supports direct calls and explicit imports in test bodies and inline modules.
It reports an unknown cfg that could affect evidence and leaves glob imports,
macro expansions and calls through wrappers to the runtime tests.

Exemptions: `crates/conformance/conformance-coverage-exempt.txt`, one
`<crate> <requirement-id>: <reason>` per line; the `call_deadline` requirement
also reads `crates/conformance/call-deadline-exempt.txt` (`<crate>: <reason>`).
An exemption for a requirement that does not apply, or is already met, fails
the run, so the list cannot go stale.

Usage: scripts/conformance-coverage.py   (from the repo root)
"""

import json
import os
import re
import subprocess
import sys
from pathlib import Path

SNAPSHOT = "crates/conformance/declared-capabilities.json"
EXEMPT = "crates/conformance/conformance-coverage-exempt.txt"
CALL_EXEMPT = "crates/conformance/call-deadline-exempt.txt"
INTEROP = "crates/interop-tests/tests"
TARGET = "x86_64-unknown-linux-gnu"
PROFILE = f"{TARGET} --all-features"
HELPER = Path(__file__).resolve().with_name("conformance-evidence") / "Cargo.toml"
ROLE_DIRS = {"sources": ("source", "crates/source"), "sinks": ("sink", "crates/sink")}


RAW_STRING = re.compile(r'b?r(#*)"')
CHAR_LITERAL = re.compile(r"'(\\(x[0-9a-fA-F]{2}|u\{[0-9a-fA-F]+\}|.)|[^\\'\n])'")


def strip_comments(text):
    """Rust source without comments and with every string/char literal emptied,
    so a `/*`, `//` or brace inside a literal changes nothing."""
    out, i, n = [], 0, len(text)
    while i < n:
        c = text[i]
        if text.startswith("//", i):
            j = text.find("\n", i)
            i = n if j < 0 else j
        elif text.startswith("/*", i):
            depth, i = 1, i + 2
            while i < n and depth:
                if text.startswith("/*", i):
                    depth, i = depth + 1, i + 2
                elif text.startswith("*/", i):
                    depth, i = depth - 1, i + 2
                else:
                    i += 1
        elif (c in "rb") and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_")) and RAW_STRING.match(text, i):
            m = RAW_STRING.match(text, i)
            close = '"' + m.group(1)
            j = text.find(close, m.end())
            out.append('""')
            i = n if j < 0 else j + len(close)
        elif c == '"':
            i += 1
            while i < n and text[i] != '"':
                i += 2 if text[i] == "\\" else 1
            out.append('""')
            i += 1
        elif c == "'":
            m = CHAR_LITERAL.match(text, i)
            if m:
                out.append("' '")
                i = m.end()
            else:
                out.append(c)
                i += 1
        else:
            out.append(c)
            i += 1
    return "".join(out)


IGNORED_TEST = re.compile(r"#\[ignore\b[^\]]*\]")
FN_OPEN = re.compile(r"\bfn\s+\w+[^{;]*\{")


def drop_ignored_tests(text):
    """Test source without the functions marked `#[ignore]`, which a plain
    `cargo test` never runs. Expects comment-stripped input. One left-to-right
    pass over kept segments (no re-scan of the rest after every removal)."""
    out, pos = [], 0
    while True:
        m = IGNORED_TEST.search(text, pos)
        if not m:
            out.append(text[pos:])
            return "".join(out)
        out.append(text[pos : m.start()])
        f = FN_OPEN.search(text, m.end())
        if not f:
            return "".join(out)
        depth, i = 1, f.end()
        while i < len(text) and depth:
            depth += {"{": 1, "}": -1}.get(text[i], 0)
            i += 1
        pos = i


def non_test_source(text):
    """The file without its trailing `#[cfg(test)] mod …` block(s)."""
    m = re.search(r"#\[cfg\(test\)\]\s*(pub(\([^)]*\))?\s+)?mod\s+\w+\s*\{", text)
    return text[: m.start()] if m else text


def crate_sources(crate_dir):
    out = []
    src = os.path.join(crate_dir, "src")
    for root, dirs, files in os.walk(src):
        dirs[:] = sorted(d for d in dirs if d != "tests")
        for f in sorted(files):
            if not f.endswith(".rs") or f == "tests.rs" or f.endswith("_tests.rs"):
                continue
            with open(os.path.join(root, f), encoding="utf-8") as fh:
                out.append(strip_comments(non_test_source(fh.read())))
    return "\n".join(out)


def fn_bodies(text, name):
    for m in re.finditer(r"\bfn\s+" + re.escape(name) + r"\s*\([^)]*\)[^{;]*\{", text):
        depth, i = 1, m.end()
        while i < len(text) and depth:
            depth += {"{": 1, "}": -1}.get(text[i], 0)
            i += 1
        yield text[m.end() : i - 1]


def buffers(src):
    if re.search(r"faucet_common_file::delegate_sink!", src):
        return True
    for body in fn_bodies(src, "flush"):
        if re.sub(r"\s+", "", body) not in ("Ok(())", ""):
            return True
    return False


DRIVER_IMPL = re.compile(
    r"\bimpl\b[^{;]*\b(SinkDriver|SourceDriver|SqlDriver|MessageDriver|MessageConsumer|HttpDriver)\s+for\b"
)


def uses_driver(src):
    return (
        "DriverSink<" in src
        or "DriverSource<" in src
        or re.search(r"\bFileSink<", src) is not None
        or DRIVER_IMPL.search(src) is not None
    )


def applies(trigger, caps, src):
    kind, arg = trigger["kind"], trigger.get("arg")
    if kind == "always":
        return True
    if kind == "capability":
        return caps.get(arg) is True
    if kind == "write_mode":
        return arg in caps.get("write_modes", [])
    if kind == "overrides":
        return re.search(r"\bfn\s+" + re.escape(arg) + r"\s*[<(]", src) is not None
    if kind == "buffered_flush":
        return buffers(src)
    if kind == "declares":
        return re.search(r"\bBatchAtomicity::" + re.escape(arg) + r"\b", src) is not None
    if kind == "driver":
        return uses_driver(src)
    raise ValueError(f"unknown trigger kind {kind!r}")


def test_paths(crate_dir, kind, role):
    stem = kind.replace("-", "_")
    return (
        f"{crate_dir}/tests/conformance.rs",
        f"{INTEROP}/{stem}_conformance.rs",
        f"{INTEROP}/{stem}_{role}_conformance.rs",
    )


def coverage_targets(root, metadata):
    members = set(metadata["workspace_members"])
    targets = {}
    for package in metadata["packages"]:
        if package["id"] not in members:
            continue
        features = set(package["features"])
        for target in package["targets"]:
            if "test" not in target["kind"]:
                continue
            if set(target.get("required-features", ())) <= features:
                path = Path(target["src_path"]).resolve().relative_to(root).as_posix()
                targets[path] = sorted(features)
    return targets


def evidence(root, paths):
    def run(args, **kwargs):
        return subprocess.run(args, cwd=root, check=True, text=True, stdout=subprocess.PIPE, **kwargs).stdout

    metadata = json.loads(run(["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"]))
    targets = coverage_targets(root, metadata)
    cfg = {}
    for line in run(["rustc", "--print", "cfg", "--target", TARGET,
                     "--cfg", "coverage", "--cfg", "test"]).splitlines():
        key, sep, value = line.partition("=")
        values = cfg.setdefault(key, [])
        if sep:
            values.append(json.loads(value))
    tests = [{"path": path, "features": targets[path]} for path in sorted(paths & targets.keys())]
    result = json.loads(run(
        ["cargo", "run", "--quiet", "--locked", "--manifest-path", str(HELPER)],
        input=json.dumps({"cfg": cfg, "tests": tests}),
    ))
    if result.keys() != {target["path"] for target in tests}:
        raise ValueError("conformance evidence helper did not report every requested test target")
    return result


def crate_name(crate_dir):
    with open(os.path.join(crate_dir, "Cargo.toml"), encoding="utf-8") as fh:
        m = re.search(r'^name\s*=\s*"([^"]+)"', fh.read(), re.M)
    return m.group(1) if m else os.path.basename(crate_dir)


def parse_exemptions(path, with_requirement):
    """{(crate, requirement): reason} from an exemption file."""
    out, errors = {}, []
    if not os.path.exists(path):
        return out, errors
    with open(path, encoding="utf-8") as fh:
        for n, line in enumerate(fh, 1):
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            head, sep, reason = line.partition(":")
            parts = head.split()
            if not sep or not reason.strip() or len(parts) != (2 if with_requirement else 1):
                errors.append(f"{path}:{n}: expected `<crate>{' <requirement>' if with_requirement else ''}: <reason>`")
                continue
            key = (parts[0], parts[1] if with_requirement else "call_deadline")
            out[key] = reason.strip()
    return out, errors


def check(root=".", extract=evidence):
    root = Path(root).resolve()
    """Return the list of failures (empty when every requirement is met)."""
    with open(os.path.join(root, SNAPSHOT), encoding="utf-8") as fh:
        snapshot = json.load(fh)
    exempt, errors = parse_exemptions(os.path.join(root, EXEMPT), True)
    call_exempt, call_errors = parse_exemptions(os.path.join(root, CALL_EXEMPT), False)
    errors += call_errors
    exemptions = {**exempt, **call_exempt}
    used, applicable = set(), set()
    known = set()

    paths = {
        path
        for role_key, (role, base) in ROLE_DIRS.items()
        for kind in snapshot.get(role_key, {})
        for path in test_paths(f"{base}/{kind}", kind, role)
    }
    assertions_by_path = extract(root, paths)

    for role_key, (role, base) in ROLE_DIRS.items():
        reqs = [r for r in snapshot.get("requirements", []) if r["role"] == role]
        for kind, caps in sorted(snapshot.get(role_key, {}).items()):
            crate_dir = os.path.join(root, base, kind)
            if not os.path.isdir(crate_dir):
                errors.append(f"{role} `{kind}`: no crate at {base}/{kind}")
                continue
            crate = crate_name(crate_dir)
            known.add(crate)
            src = crate_sources(crate_dir)
            assertions = {
                name
                for path in test_paths(f"{base}/{kind}", kind, role)
                for name in assertions_by_path.get(path, ())
            }
            for req in reqs:
                if not any(applies(t, caps, src) for t in req["triggers"]):
                    continue
                key = (crate, req["id"])
                applicable.add(key)
                met = not assertions.isdisjoint(req["assertions"])
                if key in exemptions:
                    used.add(key)
                    if met:
                        errors.append(
                            f"{crate} {req['id']}: exempt, but its conformance tests already call "
                            f"{' / '.join(req['assertions'])} — remove the exemption"
                        )
                    continue
                if not met:
                    errors.append(
                        f"{crate} declares `{req['id']}` ({req['summary']}) but "
                        f"its conformance tests call none of: {', '.join(req['assertions'])} ({PROFILE})"
                    )

    for key, _reason in sorted(exemptions.items()):
        if key in used:
            continue
        crate, req = key
        where = CALL_EXEMPT if req == "call_deadline" and key in call_exempt else EXEMPT
        if crate not in known:
            errors.append(f"{where}: `{crate}` is not a built-in connector crate")
        elif key not in applicable:
            errors.append(f"{where}: `{crate} {req}` does not apply to that crate — remove it")
    return errors


def main(extract=evidence):
    try:
        errors = check(extract=extract)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"conformance coverage: evidence collection failed for {PROFILE}: {error}", file=sys.stderr)
        return 1
    if errors:
        print("conformance coverage: declared capabilities without their conformance test:")
        for e in errors:
            print(f"  - {e}")
        print(
            "\nCall the named assertion from the crate's tests/conformance.rs, or list it in "
            f"{EXEMPT} with the reason it cannot run in CI. The table is "
            "faucet_conformance::required (docs/site/src/content/docs/reference/conformance.md)."
        )
        return 1
    print("conformance coverage: every declared capability has its conformance test")
    return 0


if __name__ == "__main__":
    sys.exit(main())
