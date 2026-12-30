#!/usr/bin/env bash
# Publish Homebrew formulas to the tap checkout in the current directory
# (#1168 R187, R383, R2-N1).
#
#   scripts/publish-formulas.sh FILE.rb...
#
# Each FILE.rb is the new formula, already in Formula/ (the artifact download
# wrote it over the checked-out tap). They are set aside first, then, up to
# three times: the tap branch tip is fetched, the checkout is reset to it, and
# each formula is compared with the tip's own copy (scripts/formula.py):
#   unchanged (a re-run of the same release) -> no commit
#   older than the tap's                      -> no commit, a warning
#   otherwise                                 -> commit `<name> <version>`
# The push happens only when something was committed. A rejected push (the tap
# moved) goes round again from the fetched tip, so a newer version that arrived
# in between turns this one into a skip. Any other error fails the script.
#
# TAP_BRANCH overrides the branch (default: the checked-out one); git user
# name and email must be configured by the caller.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
formula="$here/formula.py"
branch="${TAP_BRANCH:-$(git rev-parse --abbrev-ref HEAD)}"
if [ "$#" -eq 0 ]; then echo "usage: publish-formulas.sh FILE.rb..." >&2; exit 2; fi

stash="$(mktemp -d)"
trap 'rm -rf "$stash"' EXIT
for f in "$@"; do cp "Formula/$f" "$stash/$f"; done

for attempt in 1 2 3; do
  git fetch --quiet origin "$branch"
  git reset --quiet --hard "origin/$branch"
  for f in "$@"; do
    existing="$stash/existing-$f"
    if git cat-file -e "origin/$branch:Formula/$f" 2>/dev/null; then
      git show "origin/$branch:Formula/$f" >"$existing"
    else
      : >"$existing"
    fi
    rc=0
    python3 "$formula" compare "$stash/$f" "$existing" || rc=$?
    case "$rc" in
      0)
        mkdir -p Formula
        cp "$stash/$f" "Formula/$f"
        git add "Formula/$f"
        git commit --quiet -m "${f%.rb} $(python3 "$formula" version "$stash/$f")"
        ;;
      10) echo "$f is unchanged on the tap; nothing to publish" ;;
      11) echo "::warning::$f is older than the tap's; not moving the tap backwards" ;;
      *) echo "::error::cannot compare $f (status $rc)"; exit 1 ;;
    esac
  done
  if [ "$(git rev-list --count "origin/$branch..HEAD")" -eq 0 ]; then
    echo "nothing to push"
    exit 0
  fi
  if git push origin "HEAD:$branch"; then
    exit 0
  fi
  echo "push rejected (attempt $attempt); fetching the tap again"
done
echo "::error::could not push the formulas after 3 attempts"
exit 1
