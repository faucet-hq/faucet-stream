#!/usr/bin/env python3
"""Pure release-pipeline decisions, so each is testable without GitHub (#1168).

The container, chart and release workflows used to hold these as shell
snippets nothing could test. Each subcommand reads its inputs from flags and
prints its answer on stdout; `docker-images.yml` and `release-binaries.yml`
call them.

  image-tags      the tag set one image profile is published under (R206)
  chart-version   chart and app version of the Helm chart being packaged (R181)
  bundle-readme   the README inside the deploy bundle (R184)
  release-flags   the `gh release edit` flags that decide "latest" (R382)

Only published, stable `faucet-cli-vX.Y.Z` releases order the floating tags
and the "latest" marker. A pre-release suffix is never stable, a draft is
ignored, and other crates' releases are ignored. Versions compare numerically.
"""

from __future__ import annotations

import argparse
import json
import re
import sys

TAG_PREFIX = "faucet-cli-v"
STABLE = re.compile(r"^faucet-cli-v(\d+)\.(\d+)\.(\d+)$")
SEMVER = re.compile(r"^(\d+)\.(\d+)\.(\d+)$")
LIST_LIMIT = 200


class PlanError(Exception):
    """An input the plan must not guess about: the caller exits non-zero."""


def stable_version(tag: str) -> tuple[int, int, int] | None:
    """(major, minor, patch) of a stable `faucet-cli-vX.Y.Z` tag, else None."""
    m = STABLE.match(tag)
    return tuple(int(g) for g in m.groups()) if m else None  # type: ignore[return-value]


def parse_published(raw: str) -> list[dict]:
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as e:
        raise PlanError(f"the published release list is not JSON: {e}") from e
    if not isinstance(data, list):
        raise PlanError("the published release list is not a JSON array")
    return data


def published_stable(published: list[dict]) -> set[tuple[int, int, int]]:
    """Versions of published (not draft, not pre-release) stable faucet-cli releases."""
    found = set()
    for entry in published:
        if entry.get("isDraft") or entry.get("isPrerelease"):
            continue
        version = stable_version(str(entry.get("tagName", "")))
        if version:
            found.add(version)
    return found


def is_highest_stable(tag: str, published: list[dict]) -> bool:
    """True when `tag` is a stable release no published stable release exceeds."""
    version = stable_version(tag)
    if version is None:
        return False
    return version >= max(published_stable(published) | {version})


# -- R206 --------------------------------------------------------------------


def image_tags(
    image: str, profile: str, release: str, sha: str, published: list[dict], limit: int = LIST_LIMIT
) -> list[str]:
    """Tags for one profile. `release` is the version being published ("" = a snapshot).

    The immutable `:<version>-<profile>` (and `:<version>` for `full`) always
    go out. Floating tags (`:<profile>`, and `:latest` for `full`) move only
    when this release is the highest stable published faucet-cli release (the
    release itself counts as published), so a re-image of an older release or a
    pre-release never moves them backwards. Fails closed, like `release_flags`,
    when the release list is a full page without any stable faucet-cli release:
    the highest cannot be known, so no floating tag moves on a guess.
    """
    if not release:
        return [f"{image}:{profile}-{sha[:12]}"]
    tags = [f"{image}:{release}-{profile}"]
    if profile == "full":
        tags.append(f"{image}:{release}")
    if stable_version(f"{TAG_PREFIX}{release}") is not None and len(published) >= limit and not published_stable(published):
        raise PlanError(
            f"the release list is a full page ({limit}) with no stable faucet-cli release, "
            "so the highest version cannot be determined; not moving the floating tags"
        )
    if is_highest_stable(f"{TAG_PREFIX}{release}", published):
        tags.append(f"{image}:{profile}")
        if profile == "full":
            tags.append(f"{image}:latest")
    return tags


# -- R181 --------------------------------------------------------------------


def chart_version(event: str, release: str, sha: str, app: str, chart_matches_tag: bool) -> dict:
    """{'chart_version', 'app_version'} for the chart being packaged.

    `app` is Chart.yaml's appVersion. The app version is the image tag the
    chart will default to, so it must name an image the run pushed:
      release event                  -> the release version, both
      manual with `release: X.Y.Z`   -> app X.Y.Z (the images are `:X.Y.Z-<profile>`
                                        and `:X.Y.Z`); chart X.Y.Z when the chart is
                                        identical to that release's, else `<app>-g<sha12>`
      manual snapshot                -> app `full-<sha12>`, chart `<app>-g<sha12>`
    """
    snapshot_chart = f"{app}-g{sha[:12]}"
    if event == "release":
        if not release:
            raise PlanError("a release event needs the release version")
        return {"chart_version": release, "app_version": release}
    if release:
        return {
            "chart_version": release if chart_matches_tag else snapshot_chart,
            "app_version": release,
        }
    return {"chart_version": snapshot_chart, "app_version": f"full-{sha[:12]}"}


# -- R184 --------------------------------------------------------------------


def bundle_readme(registry: str, owner: str, repo: str, chart_version: str, app_version: str, ref: str) -> str:
    """README of the deploy bundle: it holds a Dockerfile that needs the repository."""
    return f"""# faucet-stream deployment bundle (v{chart_version})

A Helm chart and, for reference, the Dockerfile the images are built from.

## Container image (prebuilt, GHCR)
    docker pull {registry}/{owner}/faucet-stream:{app_version}

## Helm chart (OCI, GHCR)
    helm install faucet oci://{registry}/{owner}/charts/faucet-stream --version {chart_version}

## Or from this bundle
    helm install faucet ./helm-chart --set image.tag={app_version}

## Building the image yourself
The Dockerfile in this bundle builds the workspace it sits in (`COPY . .`), so
it cannot be built from the bundle alone. Build from a checkout of the source:

    git clone https://github.com/{repo}
    cd faucet-stream && git checkout {ref}
    docker build -t faucet:local .
"""


# -- R382 --------------------------------------------------------------------


def release_flags(tag: str, prerelease: bool, published: list[dict], limit: int = LIST_LIMIT) -> tuple[list[str], str]:
    """(`gh release edit` flags, notice) for a release whose assets are uploaded.

    * pre-release tag             -> never latest
    * stable and the highest      -> mark it latest
    * stable but not the highest  -> no latest flag at all: the current latest
      is left untouched, never moved backwards and never explicitly cleared
    Fails closed when the release list is a full page without any stable
    faucet-cli release: the highest cannot be known.
    """
    if not tag.startswith(TAG_PREFIX):
        raise PlanError(f"{tag!r} is not a faucet-cli release tag")
    version = stable_version(tag)
    if prerelease or version is None:
        return ["--prerelease=true", "--draft=false", "--latest=false"], ""
    if len(published) >= limit and not published_stable(published):
        raise PlanError(
            f"the release list is a full page ({limit}) with no stable faucet-cli release, "
            "so the highest version cannot be determined; not changing 'latest'"
        )
    if is_highest_stable(tag, published):
        return ["--prerelease=false", "--draft=false", "--latest"], ""
    return (
        ["--prerelease=false", "--draft=false"],
        f"{tag} is not the highest stable faucet-cli release; 'latest' is left as it is",
    )


# -- CLI ---------------------------------------------------------------------


def _bool(value: str) -> bool:
    return value.strip().lower() in ("1", "true", "yes")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="command", required=True)

    p = sub.add_parser("image-tags")
    p.add_argument("--image", required=True)
    p.add_argument("--profile", required=True)
    p.add_argument("--release", default="")
    p.add_argument("--sha", required=True)
    p.add_argument("--published", required=True, help="JSON from `gh release list --json tagName,isPrerelease,isDraft`")
    p.add_argument("--limit", type=int, default=LIST_LIMIT)

    p = sub.add_parser("chart-version")
    p.add_argument("--event", required=True)
    p.add_argument("--release", default="")
    p.add_argument("--sha", required=True)
    p.add_argument("--app", required=True)
    p.add_argument("--chart-matches-tag", default="false")

    p = sub.add_parser("bundle-readme")
    p.add_argument("--registry", required=True)
    p.add_argument("--owner", required=True)
    p.add_argument("--repo", required=True)
    p.add_argument("--chart-version", required=True)
    p.add_argument("--app-version", required=True)
    p.add_argument("--ref", required=True, help="tag or commit to check out")

    p = sub.add_parser("release-flags")
    p.add_argument("--tag", required=True)
    p.add_argument("--prerelease", default="false")
    p.add_argument("--published", required=True)
    p.add_argument("--limit", type=int, default=LIST_LIMIT)

    args = ap.parse_args(argv)
    try:
        if args.command == "image-tags":
            tags = image_tags(args.image, args.profile, args.release, args.sha, parse_published(args.published), args.limit)
            print(",".join(tags))
        elif args.command == "chart-version":
            out = chart_version(args.event, args.release, args.sha, args.app, _bool(args.chart_matches_tag))
            print(f"v={out['chart_version']}")
            print(f"app={out['app_version']}")
        elif args.command == "bundle-readme":
            print(bundle_readme(args.registry, args.owner, args.repo, args.chart_version, args.app_version, args.ref), end="")
        else:
            flags, notice = release_flags(args.tag, _bool(args.prerelease), parse_published(args.published), args.limit)
            if notice:
                print(f"::notice::{notice}", file=sys.stderr)
            print(" ".join(flags))
    except PlanError as e:
        print(f"release-plan: {e}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
