#!/usr/bin/env bash
# Finish a faucet-cli GitHub release once its assets are uploaded: undraft it,
# set its pre-release flag and decide whether it becomes "latest" (#1168 R382).
#
#   scripts/flip-release.sh TAG [--prerelease true|false] [--target SHA] [--dry-run]
#
# release-plz creates the release as an ordinary stable release but not marked
# latest (`git_release_latest = false`), so `/releases/latest/download/...`
# keeps naming the previous release, whose installer exists, until this script
# marks the new one: after the installer and archives are on it, and only when
# it is the highest stable faucet-cli release (scripts/release-plan.py
# release-flags). A re-run for an older tag leaves "latest" alone.
#
# Used by the `host` job of release-binaries.yml and, for a rehearsal
# (--dry-run) or a recovery, by release-latest.yml.
#
# Steps: list the published releases (fail closed), compute the flags, check
# the release carries the installer and an archive, edit, then assert the state
# the flags promise. `GH` overrides the gh binary (tests); `RELEASE_PLAN` the
# planner.
set -euo pipefail

gh="${GH:-gh}"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
plan="${RELEASE_PLAN:-$here/release-plan.py}"

tag="${1:?usage: flip-release.sh TAG [--prerelease true|false] [--target SHA] [--dry-run]}"
shift
prerelease=""
target=""
dry=false
while [ $# -gt 0 ]; do
  case "$1" in
    --prerelease) prerelease="$2"; shift 2 ;;
    --target) target="$2"; shift 2 ;;
    --dry-run) dry=true; shift ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done
if [ -z "$prerelease" ]; then
  # A version with a pre-release suffix is a pre-release.
  if [[ "$tag" =~ ^faucet-cli-v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then prerelease=false; else prerelease=true; fi
fi

list_releases() {
  "$gh" release list --limit 200 --json tagName,isPrerelease,isDraft,isLatest
}

list="$(list_releases)" || { echo "::error::could not list the releases; 'latest' is not changed"; exit 1; }
flags="$(python3 "$plan" release-flags --tag "$tag" --prerelease "$prerelease" --published "$list")" \
  || { echo "::error::could not decide the release flags; 'latest' is not changed"; exit 1; }
read -ra flag_args <<<"$flags"

assets="$("$gh" release view "$tag" --json assets --jq '.assets[].name')"
if ! grep -qxF 'faucet-cli-installer.sh' <<<"$assets"; then
  echo "::error::$tag has no faucet-cli-installer.sh yet; not marking it latest"
  exit 1
fi
if ! grep -q '\.tar\.xz$' <<<"$assets"; then
  echo "::error::$tag has no archive (*.tar.xz) yet; not marking it latest"
  exit 1
fi

edit=("$gh" release edit "$tag")
if [ -n "$target" ]; then edit+=(--target "$target"); fi
edit+=("${flag_args[@]}")

state() {
  jq -c --arg t "$tag" '.[] | select(.tagName == $t) | {isLatest, isPrerelease, isDraft}' <<<"$1"
}
before="$(state "$list")"
if [ -z "$before" ]; then
  echo "::error::$tag is not in the release list"
  exit 1
fi
echo "current state:  $before"
echo "would run:      ${edit[*]}"
if [ "$dry" = true ]; then
  echo "dry run: nothing changed"
  exit 0
fi

"${edit[@]}"

after="$(state "$(list_releases)")"
echo "state after:    $after"
want_pre=false
case " ${flag_args[*]} " in *" --prerelease=true "*) want_pre=true ;; esac
check() {
  [ "$(jq -r "$1" <<<"$after")" = "$2" ] || { echo "::error::$tag: expected $1 == $2, got $after"; exit 1; }
}
check .isDraft false
check .isPrerelease "$want_pre"
case " ${flag_args[*]} " in
  *" --latest "*) check .isLatest true ;;
  *" --latest=false "*) check .isLatest false ;;
  *) check .isLatest "$(jq -r .isLatest <<<"$before")" ;;
esac
echo "$tag finished"
