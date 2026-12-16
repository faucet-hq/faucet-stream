# Per-target config schema snapshots

One JSON Schema per `faucet schema` target, as the full build emits it:

```
schemas/targets/<class>/<name>.json
```

`<class>` is `source`, `sink`, `transform`, `state` or `block`, so
`source/rest.json` is what `faucet schema source rest` prints and
`block/sla.json` what `faucet schema sla` prints. `faucet schema --list --json`
lists every target with its class and name. The composed `config` schema is not
here (it is `schemas/faucet.schema.json`), and neither is the `secrets` grammar
reference, which is not a JSON Schema.

The files exist so that a change to any config type shows up in review as a
diff, and so that a script can tell a breaking change from an additive one
without building anything.

## How they are produced

They are generated, never edited by hand:

```bash
cargo test -p faucet-cli --all-features --test schema_quality -- --ignored regenerate
```

The test writes every target of the all-features build, pretty-printed in the
order the schema is emitted, and removes files that no longer have a target.
Run it after changing a config field, a doc comment on one, or a schema
annotation, and commit the result with the change.

## Which test proves them

`cli/tests/schema_quality.rs`:

- `snapshots_cover_current_build` runs in every build. Every node the build
  emits must be in the committed file of its target. A missing file fails.
- `snapshots_are_exact` runs in the full build. Each file must equal the
  emitted schema, key order included, and no file may be left without a target.
- `schema_output_is_deterministic` generates every target twice and compares.

The same test file runs the quality gate over the live schemas (see the
connector authoring guide), so a snapshot is always the schema that passed it.

## Breaking changes

`scripts/schema-breaking.py` compares this directory with the same directory
at a baseline git ref and classifies every difference. CI runs it in the
`Doc counts` job. The baseline is the newest `faucet-cli-v*` release tag:
breaking means "breaks a config a released faucet accepts", so a field added
and removed between two releases is not a break. Until a release carries this
directory, a pull request is compared with its base commit instead.

| Class | Differences |
|---|---|
| breaking | a target or property removed; a property made required; a type narrowed (a type dropped, "any" made typed, an enum or constant added); an enum value or union variant removed; a tag constant changed; a tighter bound or pattern; `additionalProperties` closed |
| additive | a new target, property, enum value or variant; a type widened; a bound or `required` relaxed |
| renamed | a one-to-one rename with the old spelling listed under `x-faucet-aliases` on both the object and its new property. The comparison also checks the new property’s constraints against the earlier ones |
| behavioural | a changed `default` |

Descriptions, titles, examples and every `x-*` keyword are not differences.
`$ref`s are followed on both sides, so renaming a type is not one either, and
an enum compares the same whether it is written as `enum` or as a `oneOf` of
constants.

Only a breaking difference fails. On a push (no pull request) the script only
reports. A baseline that cannot be read is an error, not a pass.

## Accepting a break

A breaking config schema change needs a major release the owner has approved.
Once it is approved, add the line the script prints to
`schemas/breaking-accepted.txt`:

```
<baseline-tag> <target> <pointer> <kind>  # reason
```

For example:

```
faucet-cli-v1.18.2 source:rest /properties/old_field property-removed  # replaced by new_field in 2.0
```

`<pointer>` is `-` for the target itself. The reason is required. An entry
names the baseline tag it was accepted against, so after the next release it
no longer applies and the script refuses it as stale: remove it then.

Run it locally from the repository root:

```bash
git fetch origin 'refs/tags/faucet-cli-v*:refs/tags/faucet-cli-v*'
python3 scripts/schema-breaking.py --baseline-ref <newest faucet-cli-v* tag>
python3 scripts/schema-breaking.py --baseline-ref <tag> --json
```
