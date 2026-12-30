# Releasing faucet-stream

*The release process for maintainers — the automated default, the manual fallback, and the gotchas that have bitten real releases.*

faucet-stream is a Cargo workspace of independently-versioned crates published to
[crates.io](https://crates.io), plus the `faucet` CLI binary distributed as
prebuilt archives. This document is the public release runbook. It is
intentionally maintainer-facing; contributors do not need it to open a PR.

> **Versioning rule:** every crate we deploy is versioned **`1.0.0` or higher —
> never `0.x`**. A *new* crate is created at `1.0.0`. Existing crates keep their
> independent published versions. Semver is enforced by the `cargo-semver-checks`
> CI gate on the public API.

## The default path — release-plz

Day-to-day releases go through [release-plz](https://release-plz.dev/)
(`release-plz.toml` + `.github/workflows/release-plz.yml`):

```mermaid
flowchart LR
    A[push to main] --> B["release-plz scans commits<br/>since each crate's last tag"]
    B --> C["opens/updates a<br/>'chore: release' PR<br/>(version bumps + per-crate CHANGELOG)"]
    C --> D[maintainer merges the release PR]
    D --> E["publish to crates.io<br/>in dependency order"]
    E --> F["push per-crate tags<br/>&lt;crate&gt;-v&lt;X.Y.Z&gt;"]
    F --> G["faucet-cli-v* tag triggers<br/>prebuilt-binary build"]
```

1. On every push to `main`, release-plz scans for `feat` / `fix` / `perf`
   commits since each crate's last `<crate>-v<X.Y.Z>` tag.
2. It opens (or updates) a **`chore: release` PR** that bumps only the affected
   crates and prepends a section to each bumped crate's **per-package
   `CHANGELOG.md`**.
3. Merging that PR publishes to crates.io **in dependency order** (release-plz
   waits for sparse-index propagation between dependents) and pushes the tags.

Only `feat` / `fix` / `perf` commits trigger a version bump
(`release_commits = "^(feat|fix|perf)"`), so `docs` / `chore` / `refactor` /
`test` / `ci` / `build` commits never cause a publish. **Write
[Conventional Commit](https://www.conventionalcommits.org/) subjects** so this
classification and the changelog grouping work.

### Required secrets

- **`CARGO_REGISTRY_TOKEN`** — required, for publishing to crates.io.
- **`RELEASE_PLZ_TOKEN`** (PAT or GitHub App) — recommended, so the release PR
  and its tags trigger downstream CI/builds. GitHub forbids the default
  `GITHUB_TOKEN` from triggering downstream workflows.
- **`HOMEBREW_TAP_TOKEN`** — PAT with repo scope on the tap repo, for the
  Homebrew publish step (see below). Without it, archives/installer still
  publish; only the tap push fails.

## Prebuilt binaries — cargo-dist

When release-plz pushes a `faucet-cli-v*` tag, `dist-workspace.toml` +
`.github/workflows/release-binaries.yml` build prebuilt `faucet` binaries:
GitHub Release archives for four targets (macOS arm64/x86_64, Linux
x86_64/aarch64 — all on native runners), a `curl | sh` installer, SHA256
checksums, and a Homebrew formula pushed to the `homebrew-faucet-stream` tap.

- release-plz owns the GitHub Release (`create-release = false`); dist only
  uploads artifacts to it.
- Shipped feature set: CLI `default` + `serve`, `serve-ui`, `schedule`,
  `lineage`. Excluded: `transform-sql`, `otel`, `triggers*`, `catalog`,
  `serve-history-*` (documented in the installation guide).
- **Tag-trigger gotcha:** tags pushed with the default `GITHUB_TOKEN` do **not**
  trigger workflows. If `RELEASE_PLZ_TOKEN` is not configured, the binary build
  will not fire automatically after a release — dispatch it manually with
  `gh workflow run release-binaries.yml --ref faucet-cli-vX.Y.Z`.
- A dispatch runs only on a `faucet-cli-vX.Y.Z` tag ref (and `tag`, if given,
  must name that tag). Re-running keeps release assets whose bytes match and
  refuses ones that differ; pass `-f replace_assets=true` to replace them. A
  regenerated `.sigstore.json` bundle for an asset that did not change is kept
  as it is (the old bundle stays valid for the same subject).

### Which release is "latest"

release-plz creates the faucet-cli GitHub release as an ordinary stable release
that is **not** marked latest (`git_release_latest = false` in
`release-plz.toml`), so `/releases/latest/download/faucet-cli-installer.sh` (the
README installer, `mise`, API consumers) keeps naming the previous release,
whose installer exists, while the binaries build. The `host` job of
`release-binaries.yml` then uploads the installer, archives and bundles and runs
`scripts/flip-release.sh`: it undrafts the release and marks it latest only when
it is the **highest stable** faucet-cli release (a pre-release never; a re-run
for an older tag leaves latest alone). "Latest" therefore means the installer,
archives and bundles are attached; the SLSA provenance, connector feed,
Homebrew and helm-bundle jobs run after it.

- The `published` release event, the image build and the site see an ordinary
  stable release at creation as before. The **floating image tags**
  (`:latest`, `:<profile>`) move when the images are published, at the
  `published` event, before `/releases/latest` flips; the gap is the binary
  build time.
- **Recovery** (the binary workflow failed after the upload, or never ran, so
  the release is left not-latest): once its assets are verified, dispatch
  `release-latest.yml` from `main` with the tag and `dry_run=false` (or run
  `gh release edit faucet-cli-vX.Y.Z --latest`). The reverse (the wrong release
  is marked latest): `release-latest.yml` for the release that should be latest.
- **Rehearsal:** dispatch `release-latest.yml` with `dry_run=true` (the
  default) on the previous tag before a release: it prints the command it would
  run and the release's current `isLatest` / `isPrerelease` / `isDraft`.
- The first release after this was introduced is the live test of the
  `git_release_latest` key against the pinned release-plz.

### Running CI on the release PR

The release PR skips CI unless it carries the `release-ci` label. Adding the
label later does not start a run (a re-run reuses the original event): add it,
then **close and reopen the PR** (the `reopened` event starts a fresh run that
sees the label) or push to it. There is deliberately no `labeled` trigger: it
would start a full run for every label ever added, and a cheap run for an
unrelated label could post green required checks while the real run is pending.

### Docker images

Per-profile images are pushed by digest, the digest is pulled back and
smoke-tested, and only then tagged (`.github/workflows/docker-images.yml`).
Merge jobs queue per profile, so a release publish and a manual re-image of the
same profile wait for one another; a pending run replaced by a newer one for the
profile is cancelled by GitHub: re-run it with
`gh workflow run docker-images.yml -f push=true -f release=X.Y.Z`.

## The manual fallback

`.github/workflows/release.yml` ("Release (manual fallback)") is a
`workflow_dispatch` workflow for ad-hoc or bulk re-publishes (a registry
incident, re-publishing every crate from a known-good revision). It bumps with
`cargo-release` and publishes in **waves of 5**; it waits 15 minutes only after a wave
that actually published something (waves of crates already on the index are
skipped without waiting). Use it only as a fallback; day-to-day releases go through release-plz.
Both paths share the `<crate>-v<X.Y.Z>` tag format so they do not fight.

## Gotchas learned the hard way

These bit during real releases; re-read before any bulk or local publish:

1. **The `no-commit-to-branch` pre-commit hook blocks commits to `main`.** Use
   `git commit --no-verify` for release commits — this is the intended escape;
   CI's release-plz does not run pre-commit.
2. **crates.io new-crate rate limit is a burst of 5, then 1 per 10 minutes.**
   Publishing many *new* crate names drips slowly. `cargo release --execute`
   **aborts** when publishing >30 new crates — do not use it for a large bulk
   publish. Instead drive a **resumable, 429-aware per-crate `cargo publish`
   loop** in dependency order that skips already-published crates (via the
   sparse index), sleeps ~10.5 min on `429`, and aborts on any genuine error.
   New *versions* of existing crates use a separate, generous bucket — fast.
3. **`cargo-release` bumps `Cargo.toml` only — not version strings in
   README/docs.** `faucet-* = "X.Y"` install examples baked into a published
   crate cannot be edited after publish. **Bump README/docs install examples
   before publishing.**
4. **The per-crate publish order must include dev-dependency edges** — a
   versioned dev-dep blocks `cargo publish` until its dep is on crates.io.
   Compute the order over *all* dependency kinds; confirm there is no dev-dep
   cycle.
5. **Keep `Cargo.lock` in sync** — after a bump, run `cargo update --workspace`
   for the bumped members.

## docs.rs

Every publishable crate must render its full API (including feature-gated code)
on docs.rs. This requires two pieces on **every** crate:

- a `[package.metadata.docs.rs]` block with `all-features = true` and
  `rustdoc-args = ["--cfg", "docsrs"]`;
- `#![cfg_attr(docsrs, feature(doc_cfg))]` as the first line of `lib.rs`.

Verify locally:
`RUSTDOCFLAGS="--cfg docsrs" rustup run nightly cargo doc --workspace --all-features --no-deps`
(must be clean). A new crate missing either piece is documented incompletely.

## Pre-release checklist

- [ ] CI is green on `main` (all required checks).
- [ ] README/docs install examples reflect the new version.
- [ ] The docs.rs dry-run above is clean.
- [ ] `cargo publish --dry-run` passes for changed crates.
- [ ] For a new crate: version is `1.0.0`, keywords/categories set, docs.rs
  block + `doc_cfg` present, added to the umbrella + CLI features, the CI
  `feature-check` matrix, and (if a connector) `cli/connectors/registry.json`.

## Related

- [Contributing](./CONTRIBUTING.md) · [Stability policy](./docs/stability.md)
- [Architecture: extensibility](./docs/architecture/extensibility.md)
- [Documentation home](./docs/README.md)
