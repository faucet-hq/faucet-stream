#!/usr/bin/env python3
"""Classify what changed in the per-target config schema snapshots (#1030).

Compares `schemas/targets/` in the working tree with the same tree at a
baseline git ref (the highest `faucet-cli-v*` release tag: breaking means
"breaks a config a released faucet accepts") and classifies every difference:

  breaking     a target or property removed, a property made required, a type
               narrowed, an enum value or union variant removed, a tighter
               bound or pattern, `additionalProperties` closed
  additive     a new target, property, enum value or variant; anything widened
  renamed      a property whose old name is an alias of a new property
  behavioural  a changed `default`

Descriptions, titles, examples and every `x-*` keyword are not differences.
`$ref`s are expanded on both sides, so renaming a `$defs` entry is not one.

A breaking difference fails unless `schemas/breaking-accepted.txt` carries a
line for it, which a reviewer sees in the diff:

  <baseline-tag> <target> <pointer> <kind>  # reason

An entry for another baseline tag is stale and refused.

When the baseline has no `schemas/targets/` (no release carries the snapshots
yet) the comparison runs against `--fallback-ref`, the pull request's base;
when that has none either the run is the change that introduces the snapshots
and is skipped with a notice. A baseline that cannot be read is an error.

Usage: scripts/schema-breaking.py --baseline-ref <tag> [--fallback-ref <sha>]
           [--current schemas/targets] [--accepted schemas/breaking-accepted.txt]
           [--report-only] [--json]            (run from the repo root)
"""

import argparse
import collections
import json
import os
import subprocess
import sys

SNAPSHOTS = "schemas/targets"
ACCEPTED = "schemas/breaking-accepted.txt"
FAILING = "breaking"
MAX_DEPTH = 64

LOWER_BOUNDS = ("minimum", "exclusiveMinimum", "minLength", "minItems", "minProperties")
UPPER_BOUNDS = ("maximum", "exclusiveMaximum", "maxLength", "maxItems", "maxProperties")


class BaselineError(Exception):
    pass


def git(args, cwd):
    return subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True)


def read(path):
    with open(path) as f:
        return f.read()


def ref_exists(ref, cwd):
    return git(["rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}"], cwd).returncode == 0


def load_ref(ref, cwd, root=SNAPSHOTS):
    """`{target: schema}` at `ref`; empty when the ref has no snapshots."""
    if not ref_exists(ref, cwd):
        raise BaselineError(f"cannot read baseline `{ref}`: not a commit in this checkout (fetch it first)")
    listed = git(["ls-tree", "-r", "--name-only", ref, "--", root], cwd)
    if listed.returncode != 0:
        raise BaselineError(f"cannot list {root} at `{ref}`: {listed.stderr.strip()}")
    out = {}
    for path in sorted(p for p in listed.stdout.splitlines() if p.endswith(".json")):
        shown = git(["show", f"{ref}:{path}"], cwd)
        if shown.returncode != 0:
            raise BaselineError(f"cannot read {path} at `{ref}`: {shown.stderr.strip()}")
        try:
            out[target_of(path, root)] = json.loads(shown.stdout)
        except json.JSONDecodeError as e:
            raise BaselineError(f"{path} at `{ref}` is not JSON: {e}") from e
    return out


def load_dir(root):
    """`{target: schema}` from a directory; empty when it does not exist."""
    out = {}
    for base, _, files in sorted(os.walk(root)):
        for name in sorted(f for f in files if f.endswith(".json")):
            path = os.path.join(base, name)
            try:
                out[target_of(os.path.relpath(path, root), "")] = json.loads(read(path))
            except json.JSONDecodeError as e:
                raise BaselineError(f"{path} is not JSON: {e}") from e
    return out


def target_of(path, root):
    rel = path[len(root):].lstrip("/") if root else path
    return rel[: -len(".json")].replace(os.sep, "/").replace("/", ":", 1)


def deref(node, root):
    seen = set()
    while isinstance(node, dict) and isinstance(node.get("$ref"), str):
        ref = node["$ref"]
        if ref in seen or not ref.startswith("#"):
            return node
        seen.add(ref)
        target = root
        for part in ref[1:].split("/")[1:]:
            part = part.replace("~1", "/").replace("~0", "~")
            if not isinstance(target, dict) or part not in target:
                return node
            target = target[part]
        node = target
    return node


def is_null(node):
    return isinstance(node, dict) and (node.get("type") == "null" or ("const" in node and node["const"] is None))


def union(node):
    for key in ("oneOf", "anyOf"):
        if isinstance(node.get(key), list):
            return node[key]
    return None


def unwrap(node, root):
    """`(schema, nullable)` with every `$ref` followed and an `X | null` union
    reduced to `X`."""
    nullable = False
    for _ in range(MAX_DEPTH):
        node = deref(node, root)
        if not isinstance(node, dict):
            break
        branches = union(node)
        if branches is None:
            break
        rest = [b for b in branches if not is_null(deref(b, root))]
        if len(rest) != 1 or len(rest) == len(branches):
            break
        nullable, node = True, rest[0]
    return node, nullable


def types(node):
    t = node.get("type")
    if isinstance(t, str):
        return {t}
    if isinstance(t, list):
        return set(t)
    return None


def constrains(node):
    return any(k in node for k in ("type", "enum", "const", "oneOf", "anyOf", "allOf", "properties", "items", "not"))


def branch_key(branch, root, index):
    node = deref(branch, root)
    if not isinstance(node, dict):
        return f"index:{index}"
    props = node.get("properties")
    if isinstance(props, dict):
        for name, prop in props.items():
            if isinstance(prop, dict) and "const" in prop:
                return f"{name}={json.dumps(prop['const'])}"
        if len(props) == 1:
            return f"key:{next(iter(props))}"
    if "const" in node:
        return f"const:{json.dumps(node['const'])}"
    if isinstance(node.get("type"), str):
        return f"type:{node['type']}"
    return f"index:{index}"


def enum_values(node, root):
    """The values a string-enum-like schema accepts (`enum`, `const`, or a
    union of those), else None. schemars writes an enum either way depending
    on whether its variants carry doc comments."""
    node = deref(node, root)
    if not isinstance(node, dict):
        return None
    if isinstance(node.get("enum"), list):
        return list(node["enum"])
    if "const" in node:
        return [node["const"]]
    branches = union(node)
    if not branches:
        return None
    out = []
    for branch in branches:
        values = enum_values(branch, root)
        if values is None:
            return None
        out.extend(values)
    return out


def keyed_branches(branches, root):
    out = {}
    for i, branch in enumerate(branches):
        key = "_".join(branch_key(branch, root, i).split())
        while key in out:
            key += "'"
        out[key] = (i, branch)
    return out


class Differ:
    def __init__(self, target, old_root, new_root):
        self.target = target
        self.old_root = old_root
        self.new_root = new_root
        self.diffs = []

    def add(self, pointer, kind, cls, detail):
        self.diffs.append({"target": self.target, "pointer": pointer, "kind": kind, "class": cls, "detail": detail})

    def compare(self, old, new, pointer, stack=()):
        old, old_null = unwrap(old, self.old_root)
        new, new_null = unwrap(new, self.new_root)
        pair = (id(old), id(new))
        if pair in stack or len(stack) >= MAX_DEPTH:
            return
        stack = stack + (pair,)
        if old_null and not new_null:
            self.add(pointer, "type-narrowed", "breaking", "null is no longer accepted")
        elif new_null and not old_null:
            self.add(pointer, "type-widened", "additive", "null is now accepted")
        old_any = old is True or (isinstance(old, dict) and not constrains(old))
        new_any = new is True or (isinstance(new, dict) and not constrains(new))
        if old_any or new_any:
            if old_any and not new_any:
                self.add(pointer, "type-narrowed", "breaking", "any value was accepted, now it is typed")
            elif new_any and not old_any:
                self.add(pointer, "type-widened", "additive", "any value is now accepted")
            elif isinstance(old, dict) and isinstance(new, dict):
                self.default(old, new, pointer)
            return
        was, now = enum_values(old, self.old_root), enum_values(new, self.new_root)
        if was is not None and now is not None and (union(old) is not None or union(new) is not None):
            self.enum(was, now, pointer)
            self.default(old, new, pointer)
            return
        if not isinstance(old, dict) or not isinstance(new, dict):
            if old != new:
                self.add(pointer, "shape-changed", "breaking", f"{json.dumps(old)} became {json.dumps(new)}")
            return
        self.types(old, new, pointer)
        self.values(old, new, pointer)
        self.bounds(old, new, pointer)
        self.properties(old, new, pointer, stack)
        self.additional(old, new, pointer, stack)
        self.items(old, new, pointer, stack)
        self.unions(old, new, pointer, stack)
        self.default(old, new, pointer)

    def default(self, old, new, pointer):
        if old.get("default") != new.get("default") and ("default" in old or "default" in new):
            self.add(
                pointer,
                "default-changed",
                "behavioural",
                f"default {json.dumps(old.get('default'))} became {json.dumps(new.get('default'))}",
            )

    def types(self, old, new, pointer):
        was, now = types(old), types(new)
        if was is None or now is None:
            if was is not None and union(new) is None and "enum" not in new and "const" not in new:
                self.add(pointer, "type-widened", "additive", f"type {sorted(was)} was dropped")
            return
        gone = {t for t in was - now if not (t == "integer" and "number" in now)}
        came = {t for t in now - was if not (t == "integer" and "number" in was)}
        if gone:
            self.add(pointer, "type-narrowed", "breaking", f"type no longer accepts {sorted(gone)}")
        if came:
            self.add(pointer, "type-widened", "additive", f"type now accepts {sorted(came)}")

    def enum(self, was, now, pointer):
        gone = [v for v in was if v not in now]
        came = [v for v in now if v not in was]
        if gone:
            self.add(pointer, "enum-value-removed", "breaking", f"removed {json.dumps(gone)}")
        if came:
            self.add(pointer, "enum-value-added", "additive", f"added {json.dumps(came)}")

    def values(self, old, new, pointer):
        was, now = old.get("enum"), new.get("enum")
        if isinstance(was, list) and isinstance(now, list):
            self.enum(was, now, pointer)
        elif isinstance(now, list):
            self.add(pointer, "type-narrowed", "breaking", "the value is now limited to an enum")
        elif isinstance(was, list):
            self.add(pointer, "type-widened", "additive", "the enum was lifted")
        if "const" in old and "const" in new:
            if old["const"] != new["const"]:
                self.add(
                    pointer,
                    "const-changed",
                    "breaking",
                    f"{json.dumps(old['const'])} became {json.dumps(new['const'])}",
                )
        elif "const" in new:
            self.add(pointer, "type-narrowed", "breaking", "the value is now a constant")
        elif "const" in old:
            self.add(pointer, "type-widened", "additive", "the constant was lifted")

    def bounds(self, old, new, pointer):
        for keys, tighter in ((LOWER_BOUNDS, lambda was, now: now > was), (UPPER_BOUNDS, lambda was, now: now < was)):
            for key in keys:
                was, now = old.get(key), new.get(key)
                if was == now:
                    continue
                if now is None:
                    self.add(pointer, "bound-relaxed", "additive", f"{key} {was} was removed")
                elif was is None or tighter(was, now):
                    self.add(pointer, "bound-tightened", "breaking", f"{key} {was} became {now}")
                else:
                    self.add(pointer, "bound-relaxed", "additive", f"{key} {was} became {now}")
        was, now = old.get("pattern"), new.get("pattern")
        if was != now:
            if now is None:
                self.add(pointer, "bound-relaxed", "additive", "the pattern was removed")
            else:
                self.add(pointer, "bound-tightened", "breaking", f"pattern {json.dumps(was)} became {json.dumps(now)}")

    def properties(self, old, new, pointer, stack):
        was = old.get("properties") if isinstance(old.get("properties"), dict) else {}
        now = new.get("properties") if isinstance(new.get("properties"), dict) else {}
        aliases = new.get("x-faucet-aliases") if isinstance(new.get("x-faucet-aliases"), list) else []
        was_required = set(old.get("required") or [])
        now_required = set(new.get("required") or [])
        replacements = {}
        removed = was.keys() - now.keys()
        for name in now.keys() - was.keys():
            property_schema = now[name]
            if not isinstance(property_schema, dict):
                continue
            previous_names = property_schema.get("x-faucet-aliases")
            if not isinstance(previous_names, list):
                continue
            for previous in {alias for alias in previous_names if isinstance(alias, str)}:
                if previous in removed and previous in aliases:
                    replacements.setdefault(previous, []).append(name)
        claimed = collections.Counter(candidate for candidates in replacements.values() for candidate in candidates)
        renamed_required = set()
        for name in was:
            at = f"{pointer}/properties/{escape(name)}"
            if name in now:
                self.compare(was[name], now[name], at, stack)
            elif len(replacements.get(name, ())) == 1 and claimed[replacements[name][0]] == 1:
                replacement, = replacements[name]
                self.add(at, "property-renamed", "renamed", f"`{name}` is now an alias for `{replacement}`")
                self.compare(was[name], now[replacement], at, stack)
                if name in was_required:
                    renamed_required.add(replacement)
            else:
                self.add(at, "property-removed", "breaking", f"`{name}` was removed")
        for name in now:
            if name in was:
                continue
            at = f"{pointer}/properties/{escape(name)}"
            if name in now_required and name not in renamed_required:
                self.add(at, "required-added", "breaking", f"new property `{name}` is required")
            else:
                self.add(at, "property-added", "additive", f"`{name}` was added")
        for name in sorted(now_required - was_required):
            if name in was:
                at = f"{pointer}/properties/{escape(name)}"
                self.add(at, "required-added", "breaking", f"`{name}` became required")
        for name in sorted(was_required - now_required):
            if name in now:
                at = f"{pointer}/properties/{escape(name)}"
                self.add(at, "required-relaxed", "additive", f"`{name}` is no longer required")

    def additional(self, old, new, pointer, stack):
        was, now = old.get("additionalProperties", True), new.get("additionalProperties", True)
        at = f"{pointer}/additionalProperties"
        if isinstance(was, dict) and isinstance(now, dict):
            self.compare(was, now, at, stack)
        elif was is not False and now is False:
            self.add(at, "additional-properties-closed", "breaking", "unknown keys are no longer accepted")
        elif was is False and now is not False:
            self.add(at, "additional-properties-opened", "additive", "unknown keys are now accepted")
        elif was is True and isinstance(now, dict) and constrains(now):
            self.add(at, "type-narrowed", "breaking", "map values are now typed")
        elif isinstance(was, dict) and now is True and constrains(was):
            self.add(at, "type-widened", "additive", "map values are no longer typed")

    def items(self, old, new, pointer, stack):
        was, now = old.get("items"), new.get("items")
        at = f"{pointer}/items"
        if was is not None and now is not None:
            self.compare(was, now, at, stack)
        elif now is not None:
            self.compare(True, now, at, stack)
        elif was is not None:
            self.compare(was, True, at, stack)

    def unions(self, old, new, pointer, stack):
        was, now = union(old), union(new)
        if was is None and now is None:
            return
        if was is None or now is None:
            self.add(pointer, "shape-changed", "breaking", "a union was added or removed")
            return
        was = keyed_branches(was, self.old_root)
        now = keyed_branches(now, self.new_root)
        for key, (i, branch) in was.items():
            if key in now:
                self.compare(branch, now[key][1], f"{pointer}/variants/{escape(key)}", stack)
            else:
                self.add(f"{pointer}/variants/{escape(key)}", "variant-removed", "breaking", f"variant `{key}` was removed")
        for key in now:
            if key not in was:
                self.add(f"{pointer}/variants/{escape(key)}", "variant-added", "additive", f"variant `{key}` was added")


def escape(segment):
    return segment.replace("~", "~0").replace("/", "~1")


def classify(baseline, current):
    """Every difference between two `{target: schema}` maps."""
    diffs = []
    for target in sorted(set(baseline) | set(current)):
        if target not in current:
            diffs.append({"target": target, "pointer": "", "kind": "target-removed", "class": "breaking", "detail": "the target was removed"})
        elif target not in baseline:
            diffs.append({"target": target, "pointer": "", "kind": "target-added", "class": "additive", "detail": "a new target"})
        else:
            differ = Differ(target, baseline[target], current[target])
            differ.compare(baseline[target], current[target], "")
            diffs.extend(differ.diffs)
    return diffs


def parse_accepted(text, baseline_tag):
    """`({(target, pointer, kind)}, problems)` from the accepted-breaks file."""
    accepted, problems = set(), []
    for n, line in enumerate(text.splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        entry, _, reason = line.partition("#")
        parts = entry.split()
        if not reason.strip():
            problems.append(f"line {n}: an entry needs a `# reason`")
        elif len(parts) == 4:
            tag, target, pointer, kind = parts
            problems.extend(stale(n, tag, baseline_tag))
            accepted.add((target, "" if pointer == "-" else pointer, kind))
        else:
            problems.append(f"line {n}: expected `<baseline-tag> <target> <pointer> <kind>  # reason`")
    return accepted, problems


def stale(n, tag, baseline_tag):
    if tag == baseline_tag:
        return []
    return [f"line {n}: entry is for baseline `{tag}`, but the baseline is `{baseline_tag}`: remove it"]


def accepted_line(tag, diff):
    return f"{tag} {diff['target']} {diff['pointer'] or '-'} {diff['kind']}  # <reason>"


def resolve_baseline(args, cwd):
    """`(ref, snapshots)`; `ref` is None when no baseline carries snapshots."""
    baseline = load_ref(args.baseline_ref, cwd)
    if baseline:
        return args.baseline_ref, baseline
    if args.fallback_ref:
        fallback = load_ref(args.fallback_ref, cwd)
        if fallback:
            return args.fallback_ref, fallback
    return None, {}


def render(ref, diffs, unaccepted, tag):
    lines = [f"schema-breaking: compared {SNAPSHOTS} with `{ref}`: {len(diffs)} difference(s)"]
    for d in diffs:
        mark = ""
        if d["class"] == FAILING:
            mark = "" if d in unaccepted else " (accepted)"
        lines.append(f"  {d['class']}{mark}: {d['target']} {d['pointer'] or '/'}: {d['kind']}: {d['detail']}")
    if unaccepted:
        lines.append(
            f"schema-breaking: {len(unaccepted)} breaking change(s) are not accepted. A breaking config "
            f"schema change needs a major release the owner has approved; once it is, add these lines "
            f"to {ACCEPTED}:"
        )
        lines.extend(f"  {accepted_line(tag, d)}" for d in unaccepted)
    return "\n".join(lines)


def run(args, cwd, out=sys.stdout, err=sys.stderr):
    try:
        current = load_dir(os.path.join(cwd, args.current))
        ref, baseline = resolve_baseline(args, cwd)
    except BaselineError as e:
        print(f"schema-breaking: {e}", file=err)
        return 2
    if ref is None:
        tried = " or ".join(f"`{r}`" for r in (args.baseline_ref, args.fallback_ref) if r)
        print(f"schema-breaking: no baseline snapshots at {tried}; classifier skipped", file=out)
        return 0
    diffs = classify(baseline, current)
    accepted_path = os.path.join(cwd, args.accepted)
    text = read(accepted_path) if os.path.isfile(accepted_path) else ""
    accepted, problems = parse_accepted(text, args.baseline_ref)
    unaccepted = [d for d in diffs if d["class"] == FAILING and (d["target"], d["pointer"], d["kind"]) not in accepted]
    if args.json:
        doc = {"baseline": ref, "differences": diffs, "unaccepted": unaccepted, "problems": problems}
        print(json.dumps(doc, indent=2), file=out)
    else:
        print(render(ref, diffs, unaccepted, args.baseline_ref), file=out)
    for p in problems:
        print(f"schema-breaking: {args.accepted}: {p}", file=err)
    if args.report_only:
        return 0
    return 1 if unaccepted or problems else 0


def parser():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--baseline-ref", required=True, help="the release tag to compare with")
    p.add_argument("--fallback-ref", default="", help="compared with when the baseline has no snapshots")
    p.add_argument("--current", default=SNAPSHOTS)
    p.add_argument("--accepted", default=ACCEPTED)
    p.add_argument("--report-only", action="store_true", help="print the differences, never fail on them")
    p.add_argument("--json", action="store_true")
    return p


def main():
    return run(parser().parse_args(), os.getcwd())


if __name__ == "__main__":
    sys.exit(main())
