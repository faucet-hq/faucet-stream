#!/usr/bin/env bash
# The fallback release's crates.io publishing helpers (#447, #1168 R211).
#
# Source this from a bash script, then:
#
#   publish_waves WAVE_SIZE WAVE_WAIT crate@version...
#
# publishes the crates in waves, in the order given, and leaves the crates it
# could not publish in the global array `failed`. The wait between waves exists
# for crates.io's new-crate rate limit, so it is taken only after a wave that
# actually published something and only when crates remain: a wave of crates
# already on the index (a re-run) goes straight on.
#
# `publish_one` sets PUBLISHED_ANY=1 when `cargo publish` succeeded, or reported
# an upload already in flight that then had to propagate. Call it directly, never
# through `$(...)` or a pipe: that would lose the variable.
#
# CARGO, CURL and SLEEP name the commands (tests replace them). Tunables, with
# their defaults: INDEX_POLL=10, INDEX_TIMEOUT=600, PUBLISH_ATTEMPTS=5,
# PUBLISH_RETRY_WAIT=60 (dependency-propagation backoff), RATE_LIMIT_WAIT=630.

CARGO="${CARGO:-cargo}"
CURL="${CURL:-curl}"
SLEEP="${SLEEP:-sleep}"
: "${INDEX_POLL:=10}"
: "${INDEX_TIMEOUT:=600}"
: "${PUBLISH_ATTEMPTS:=5}"
: "${PUBLISH_RETRY_WAIT:=60}"
: "${RATE_LIMIT_WAIT:=630}"
PUBLISHED_ANY=0
failed=()

# custom_selection CSV ORDERED_ALL
#
# The crates a `scope=custom` release names: the comma-separated list with
# whitespace trimmed and empty entries dropped, each checked against the
# publishable workspace crates (ORDERED_ALL, space-separated), printed on one
# line in the order given. An empty list or a name that is not publishable fails
# with a message before anything is bumped or published (#1190 DIST-L19).
custom_selection() {
  local csv="$1" ordered_all="$2" name
  local names=() out=()
  IFS=',' read -ra names <<< "$csv"
  for name in "${names[@]}"; do
    name="${name// /}"
    [ -z "$name" ] && continue
    case " $ordered_all " in
      *" $name "*) out+=("$name") ;;
      *)
        echo "error: '$name' is not a publishable workspace crate" >&2
        return 1
        ;;
    esac
  done
  if [ ${#out[@]} -eq 0 ]; then
    echo "error: scope=custom needs at least one crate name in custom_crates" >&2
    return 1
  fi
  echo "${out[*]}"
}

# crates.io's sparse index serves one newline-delimited-JSON file per crate
# under a name-length-derived prefix.
index_path() {
  local name="$1"
  case ${#name} in
    1) echo "1/$name" ;;
    2) echo "2/$name" ;;
    3) echo "3/${name:0:1}/$name" ;;
    *) echo "${name:0:2}/${name:2:2}/$name" ;;
  esac
}

# "is version V of crate C resolvable yet?" - the authoritative check for both
# "already published" and "has propagated".
index_has() {
  local name="$1" version="$2"
  "$CURL" -sf "https://index.crates.io/$(index_path "$name")" \
    | jq -e --arg v "$version" 'select(.vers == $v)' >/dev/null 2>&1
}

# Block until `version` of `name` is resolvable, or time out.
wait_for_index() {
  local name="$1" version="$2" waited=0
  while [ "$waited" -lt "$INDEX_TIMEOUT" ]; do
    if index_has "$name" "$version"; then
      echo "  index: $name@$version resolvable after ${waited}s"
      return 0
    fi
    "$SLEEP" "$INDEX_POLL"
    waited=$(( waited + INDEX_POLL ))
  done
  echo "  index: $name@$version NOT resolvable after ${waited}s" >&2
  return 1
}

# Publish one crate, tolerating only the two benign outcomes: already published
# (idempotent re-run) and a dependency that has not propagated yet (retried).
# Anything else fails.
publish_one() {
  local crate="$1" version="$2" attempt=1 log rc
  if index_has "$crate" "$version"; then
    echo "  $crate@$version already on crates.io — skipping"
    return 0
  fi
  while [ "$attempt" -le "$PUBLISH_ATTEMPTS" ]; do
    echo "  Publishing $crate@$version (attempt $attempt/$PUBLISH_ATTEMPTS)..."
    log=$("$CARGO" publish -p "$crate" --no-verify 2>&1)
    rc=$?
    echo "$log"
    if [ "$rc" -eq 0 ]; then
      PUBLISHED_ANY=1
      wait_for_index "$crate" "$version" || return 1
      return 0
    fi
    # Already on the registry (a re-run, or a racing publish): fine.
    if grep -qiE "already (been )?uploaded|crate version .* is already" <<< "$log"; then
      echo "  $crate@$version already uploaded — treating as published"
      PUBLISHED_ANY=1
      wait_for_index "$crate" "$version" || return 1
      return 0
    fi
    # Dependency not visible on the index yet - the propagation race. Retry.
    if grep -qiE "no matching package named|failed to select a version|could not find .* in registry" <<< "$log"; then
      echo "  $crate: dependency not yet propagated; retrying in ${PUBLISH_RETRY_WAIT}s" >&2
      "$SLEEP" "$PUBLISH_RETRY_WAIT"
      attempt=$(( attempt + 1 ))
      continue
    fi
    # Rate limited - wait out the window and retry.
    if grep -qiE "status 429|429 too many requests|too many requests|rate limit" <<< "$log"; then
      echo "  $crate: rate limited; waiting ${RATE_LIMIT_WAIT}s" >&2
      "$SLEEP" "$RATE_LIMIT_WAIT"
      attempt=$(( attempt + 1 ))
      continue
    fi
    echo "  $crate: publish failed with a non-retriable error" >&2
    return 1
  done
  echo "  $crate: publish still failing after $PUBLISH_ATTEMPTS attempt(s)" >&2
  return 1
}

publish_waves() {
  local wave_size="$1" wave_wait="$2"
  shift 2
  local items=("$@") total=$# i wave=1 item crate version remaining
  local wave_items=()
  failed=()
  for (( i=0; i<total; i+=wave_size )); do
    wave_items=("${items[@]:i:wave_size}")
    PUBLISHED_ANY=0
    echo ""
    echo "==> Wave $wave: publishing ${wave_items[*]}"
    for item in "${wave_items[@]}"; do
      crate="${item%@*}"
      version="${item#*@}"
      if [ "$version" = "$item" ] || [ -z "$version" ]; then
        echo "  $crate: no version in cargo metadata — cannot verify publish" >&2
        failed+=("$crate (unknown version)")
        continue
      fi
      if ! publish_one "$crate" "$version"; then
        failed+=("$crate@$version")
      fi
    done
    remaining=$(( total - i - wave_size ))
    if [ "$remaining" -gt 0 ]; then
      if [ "$PUBLISHED_ANY" = 1 ]; then
        echo "==> Waiting ${wave_wait}s for crates.io rate limit reset..."
        "$SLEEP" "$wave_wait"
      else
        echo "==> Nothing was published in this wave; not waiting"
      fi
    fi
    wave=$(( wave + 1 ))
  done
}
