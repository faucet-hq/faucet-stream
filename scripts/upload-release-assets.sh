#!/usr/bin/env bash
# Upload release assets without clobbering ones that already match (#1168 R209).
#
#   TAG=faucet-cli-v1.2.3 [REPLACE_ASSETS=true] scripts/upload-release-assets.sh FILE...
#
# Or source it and call `upload_assets FILE...`. `GH` overrides the gh binary.
#
# An asset already on the release is kept when its bytes match and refused
# otherwise (exit status 1), unless REPLACE_ASSETS is true, which replaces it.
#
# A `<asset>.sigstore.json` bundle is regenerated on every run (a new signing
# time and certificate), so its bytes always differ from the uploaded one even
# when the asset did not change. The old bundle stays valid for an unchanged
# subject (the attestation binds the subject's digest), so a bundle whose
# subject was just uploaded or matched byte for byte is kept as it is. A bundle
# for an asset that differs is not kept: the asset's mismatch fails the run.
# With REPLACE_ASSETS=true bundles are replaced together with their assets.

upload_assets() {
  local gh="${GH:-gh}"
  local tag="${TAG:?TAG is not set}"
  local replace="${REPLACE_ASSETS:-false}"
  local scratch="${RUNNER_TEMP:-${TMPDIR:-/tmp}}/existing"
  local existing new=() differ=0 f name subject ok=""
  existing="$("$gh" release view "${tag}" --json assets --jq '.assets[].name')" || return 1
  mkdir -p "$scratch"

  # Assets first, so the bundles can see which subjects are unchanged.
  for f in "$@"; do
    name="$(basename "$f")"
    case "$name" in *.sigstore.json) continue ;; esac
    if ! grep -qxF -- "$name" <<<"$existing"; then
      new+=("$f")
      ok="$ok"$'\n'"$name"
    elif [ "$replace" = "true" ]; then
      "$gh" release upload "${tag}" "$f" --clobber || return 1
      ok="$ok"$'\n'"$name"
    else
      rm -f "$scratch/$name"
      "$gh" release download "${tag}" --pattern "$name" --dir "$scratch" || return 1
      if cmp -s "$f" "$scratch/$name"; then
        echo "already uploaded: $name"
        ok="$ok"$'\n'"$name"
      else
        echo "::error::${tag} already has a different $name; dispatch with replace_assets=true to replace it"
        differ=1
      fi
    fi
  done

  for f in "$@"; do
    name="$(basename "$f")"
    case "$name" in *.sigstore.json) ;; *) continue ;; esac
    subject="${name%.sigstore.json}"
    if ! grep -qxF -- "$name" <<<"$existing"; then
      new+=("$f")
    elif [ "$replace" = "true" ]; then
      "$gh" release upload "${tag}" "$f" --clobber || return 1
    elif grep -qxF -- "$subject" <<<"$ok"; then
      echo "already uploaded: $name (provenance bundle for an unchanged asset)"
    else
      rm -f "$scratch/$name"
      "$gh" release download "${tag}" --pattern "$name" --dir "$scratch" || return 1
      if cmp -s "$f" "$scratch/$name"; then
        echo "already uploaded: $name"
      else
        echo "::error::${tag} already has a different $name; dispatch with replace_assets=true to replace it"
        differ=1
      fi
    fi
  done

  if [ "${#new[@]}" -gt 0 ]; then "$gh" release upload "${tag}" "${new[@]}" || return 1; fi
  return "$differ"
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  set -euo pipefail
  upload_assets "$@"
fi
