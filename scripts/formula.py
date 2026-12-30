#!/usr/bin/env python3
"""Homebrew formula publication decisions (#1168 R187, R383).

  formula.py version FILE          print the formula's version
  formula.py compare NEW EXISTING  decide whether NEW should replace EXISTING

`compare` exits 0 to publish, 10 when the formula is unchanged (a re-run of the
same release), 11 when NEW is older than EXISTING (a re-run for an older release
must not move the tap backwards), 2 on an unreadable version. A missing or empty
EXISTING (a formula the tap does not have yet) means publish. EXISTING must come
from the tap's fetched tip (`git show origin/<branch>:Formula/<file>`), never
from the working file the artifact download just overwrote: compared with
itself every formula would read as unchanged.

Versions order by semver precedence: numeric parts compare as numbers, a
pre-release is older than its release, pre-release identifiers compare
numerically when both are numbers, else as text, and fewer identifiers are older.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

PUBLISH, UNCHANGED, DOWNGRADE, ERROR = 0, 10, 11, 2

VERSION_LINE = re.compile(r'^\s*version\s+"([^"]+)"', re.M)
URL_VERSION = re.compile(r"/releases/download/(?:[A-Za-z0-9_.-]*?-)?v?(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?)/")
SEMVER = re.compile(r"^(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$")


def formula_version(text: str) -> str:
    """The `version "x"` of a formula, else the version inside its first release url."""
    found = VERSION_LINE.search(text) or URL_VERSION.search(text)
    if not found:
        raise ValueError("no version found in the formula")
    return found.group(1)


def _ident(part: str):
    # Numeric identifiers sort before alphanumeric ones and by value.
    return (0, int(part), "") if part.isdigit() else (1, 0, part)


def precedence(version: str):
    m = SEMVER.match(version)
    if not m:
        raise ValueError(f"not a semantic version: {version!r}")
    core = tuple(int(m.group(i)) for i in (1, 2, 3))
    pre = m.group(4)
    # A release (no pre-release part) is newer than any of its pre-releases.
    return (core, 1, ()) if pre is None else (core, 0, tuple(_ident(p) for p in pre.split(".")))


def compare(new_text: str, existing_text: str | None) -> int:
    if existing_text is None or not existing_text.strip():
        return PUBLISH
    try:
        new_v = precedence(formula_version(new_text))
        old_v = precedence(formula_version(existing_text))
    except ValueError as e:
        print(f"formula: {e}", file=sys.stderr)
        return ERROR
    if new_v > old_v:
        return PUBLISH
    if new_v < old_v:
        return DOWNGRADE
    # Same version: identical bytes are a re-run; a regenerated body is published.
    return UNCHANGED if new_text == existing_text else PUBLISH


def main(argv: list[str]) -> int:
    if len(argv) == 3 and argv[1] == "version":
        try:
            print(formula_version(Path(argv[2]).read_text()))
        except (OSError, ValueError) as e:
            print(f"formula: {e}", file=sys.stderr)
            return ERROR
        return 0
    if len(argv) == 4 and argv[1] == "compare":
        try:
            new_text = Path(argv[2]).read_text()
        except OSError as e:
            print(f"formula: {e}", file=sys.stderr)
            return ERROR
        existing = Path(argv[3])
        existing_text = existing.read_text() if existing.is_file() else None
        return compare(new_text, existing_text)
    print(__doc__, file=sys.stderr)
    return ERROR


if __name__ == "__main__":
    sys.exit(main(sys.argv))
