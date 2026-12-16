import argparse
import importlib.util
import io
import json
import os
import shutil
import subprocess
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("schema_breaking", os.path.join(HERE, "schema-breaking.py"))
sb = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sb)

TAG = "faucet-cli-v9.9.9"


def obj(props, **rest):
    return {"type": "object", "properties": props, **rest}


def diff(old, new):
    return [(d["pointer"], d["kind"], d["class"]) for d in sb.classify({"source:x": old}, {"source:x": new})]


class ClassifyTest(unittest.TestCase):
    def test_identical_schemas_have_no_differences(self):
        s = obj({"a": {"type": "string"}}, required=["a"])
        self.assertEqual(diff(s, json.loads(json.dumps(s))), [])

    def test_descriptions_titles_examples_and_annotations_are_not_differences(self):
        old = obj({"a": {"type": "string", "description": "old", "x-faucet-unit": "seconds"}}, title="Old")
        new = obj({"a": {"type": "string", "description": "new", "examples": ["x"], "x-faucet-format": "uri"}})
        self.assertEqual(diff(old, new), [])

    def test_a_removed_target_is_breaking_and_a_new_one_additive(self):
        found = sb.classify({"source:a": {}, "sink:b": {}}, {"sink:b": {}, "sink:c": {}})
        self.assertEqual(
            [(d["target"], d["kind"], d["class"]) for d in found],
            [("sink:c", "target-added", "additive"), ("source:a", "target-removed", "breaking")],
        )

    def test_properties_removed_added_and_renamed(self):
        old = obj({"keep": {"type": "string"}, "gone": {"type": "string"}, "old_name": {"type": "string"}})
        new = obj({
            "keep": {"type": "string"},
            "new_name": {"type": "string", "x-faucet-aliases": ["old_name"]},
            "extra": {"type": "integer"},
        })
        new["x-faucet-aliases"] = ["old_name"]
        self.assertEqual(
            diff(old, new),
            [
                ("/properties/gone", "property-removed", "breaking"),
                ("/properties/old_name", "property-renamed", "renamed"),
                ("/properties/new_name", "property-added", "additive"),
                ("/properties/extra", "property-added", "additive"),
            ],
        )
        detail = sb.classify({"t": old}, {"t": new})[1]["detail"]
        self.assertIn("alias for `new_name`", detail)

    def test_an_alias_does_not_hide_a_change_to_the_replacement_type(self):
        old = obj({"old_name": {"type": "string"}})
        new = obj(
            {"new_name": {"type": "integer", "x-faucet-aliases": ["old_name"]}},
            **{"x-faucet-aliases": ["old_name"]},
        )
        self.assertIn(("/properties/old_name", "type-narrowed", "breaking"), diff(old, new))

    def test_an_alias_with_no_unique_replacement_is_breaking(self):
        old = obj({"old_name": {"type": "string"}, "existing": {"type": "string"}})
        claimed = {"type": "string", "x-faucet-aliases": ["old_name"]}
        for additions in ({}, {"a": {"type": "string"}}, {"a": claimed, "b": claimed}):
            with self.subTest(additions=additions):
                new = obj(
                    {"existing": {"type": "string"}, **additions},
                    **{"x-faucet-aliases": ["old_name"]},
                )
                self.assertIn(("/properties/old_name", "property-removed", "breaking"), diff(old, new))

    def test_renamed_required_properties_maintain_the_old_requirement(self):
        field = {"type": "string"}
        old = obj({"old_name": field}, required=["old_name"])
        new = obj(
            {"new_name": {**field, "x-faucet-aliases": ["old_name"]}},
            required=["new_name"],
            **{"x-faucet-aliases": ["old_name"]},
        )
        self.assertFalse(any(kind == "required-added" for _, kind, _ in diff(old, new)))
        old.pop("required")
        self.assertIn(("/properties/new_name", "required-added", "breaking"), diff(old, new))

    def test_merging_two_old_properties_into_one_alias_is_breaking(self):
        field = {"type": "string"}
        old = obj({"a": field, "b": field})
        new = obj(
            {"replacement": {**field, "x-faucet-aliases": ["a", "b"]}},
            **{"x-faucet-aliases": ["a", "b"]},
        )
        self.assertEqual(
            [pointer for pointer, kind, _ in diff(old, new) if kind == "property-removed"],
            ["/properties/a", "/properties/b"],
        )

    def test_an_alias_on_another_object_does_not_excuse_a_removal(self):
        old = obj({"inner": obj({"gone": {"type": "string"}})})
        new = obj({"inner": obj({})})
        new["x-faucet-aliases"] = ["gone"]
        self.assertEqual(diff(old, new), [("/properties/inner/properties/gone", "property-removed", "breaking")])

    def test_required_added_and_relaxed(self):
        old = obj({"a": {"type": "string"}, "b": {"type": "string"}}, required=["a"])
        new = obj({"a": {"type": "string"}, "b": {"type": "string"}, "c": {"type": "string"}}, required=["b", "c"])
        self.assertEqual(
            diff(old, new),
            [
                ("/properties/c", "required-added", "breaking"),
                ("/properties/b", "required-added", "breaking"),
                ("/properties/a", "required-relaxed", "additive"),
            ],
        )

    def test_types_narrowed_and_widened(self):
        for old, new, expected in [
            ({"type": ["string", "null"]}, {"type": "string"}, "type-narrowed"),
            ({"type": "string"}, {"type": ["string", "integer"]}, "type-widened"),
            ({"type": "number"}, {"type": "integer"}, "type-narrowed"),
            ({"type": "integer"}, {"type": "number"}, "type-widened"),
            ({}, {"type": "string"}, "type-narrowed"),
            (True, {"type": "string"}, "type-narrowed"),
            ({"type": "string"}, {"description": "anything"}, "type-widened"),
            ({"type": "string"}, True, "type-widened"),
            ({"type": "object"}, {"properties": {}}, "type-widened"),
            ({"anyOf": [{"type": "string"}, {"type": "null"}]}, {"type": "string"}, "type-narrowed"),
            ({"type": "string"}, {"anyOf": [{"type": "string"}, {"const": None}]}, "type-widened"),
            ({"type": "string"}, {"type": "string", "enum": ["a"]}, "type-narrowed"),
            ({"type": "string", "enum": ["a"]}, {"type": "string"}, "type-widened"),
            ({"type": "string"}, {"type": "string", "const": "a"}, "type-narrowed"),
            ({"type": "string", "const": "a"}, {"type": "string"}, "type-widened"),
            ({"type": "string", "const": "a"}, {"type": "string", "const": "b"}, "const-changed"),
            (False, {"type": "string"}, "shape-changed"),
            (False, False, None),
        ]:
            kinds = [k for _, k, _ in diff(obj({"f": old}), obj({"f": new}))]
            self.assertEqual(kinds, [expected] if expected else [], (old, new))
        classes = dict((k, c) for _, k, c in diff(obj({"f": {"type": "number"}}), obj({"f": {"type": "integer"}})))
        self.assertEqual(classes, {"type-narrowed": "breaking"})

    def test_enum_values_removed_and_added_in_either_spelling(self):
        listed = {"type": "string", "enum": ["a", "b"]}
        documented = {"oneOf": [{"const": "b", "description": "B."}, {"const": "c"}, {"enum": ["d"]}]}
        self.assertEqual(diff(obj({"f": listed}), obj({"f": {"type": "string", "enum": ["b", "a"]}})), [])
        self.assertEqual(
            diff(obj({"f": listed}), obj({"f": documented})),
            [("/properties/f", "enum-value-removed", "breaking"), ("/properties/f", "enum-value-added", "additive")],
        )
        same = {"oneOf": [{"const": "a", "description": "A."}, {"const": "b"}]}
        self.assertEqual(diff(obj({"f": listed}), obj({"f": same})), [])
        self.assertEqual(
            diff(obj({"f": listed}), obj({"f": {"type": "string", "enum": ["a"]}})),
            [("/properties/f", "enum-value-removed", "breaking")],
        )
        self.assertIsNone(sb.enum_values({"oneOf": [{"const": "a"}, {"type": "object"}]}, {}))
        self.assertIsNone(sb.enum_values({"oneOf": []}, {}))
        self.assertIsNone(sb.enum_values(True, {}))

    def test_bounds_and_patterns(self):
        for old, new, expected in [
            ({"minimum": 1}, {"minimum": 2}, "bound-tightened"),
            ({"minimum": 2}, {"minimum": 1}, "bound-relaxed"),
            ({}, {"minimum": 0}, "bound-tightened"),
            ({"minimum": 0}, {}, "bound-relaxed"),
            ({"maximum": 9}, {"maximum": 5}, "bound-tightened"),
            ({"maximum": 5}, {"maximum": 9}, "bound-relaxed"),
            ({"maxLength": 9}, {"maxLength": 5}, "bound-tightened"),
            ({"minItems": 1}, {"minItems": 3}, "bound-tightened"),
            ({}, {"pattern": "^a"}, "bound-tightened"),
            ({"pattern": "^a"}, {"pattern": "^b"}, "bound-tightened"),
            ({"pattern": "^a"}, {}, "bound-relaxed"),
        ]:
            base = {"type": "integer"}
            kinds = [k for _, k, _ in diff(obj({"f": {**base, **old}}), obj({"f": {**base, **new}}))]
            self.assertEqual(kinds, [expected], (old, new))

    def test_additional_properties_and_items(self):
        typed = {"type": "string"}
        for old, new, expected in [
            ({"type": "object"}, {"type": "object", "additionalProperties": False}, "additional-properties-closed"),
            ({"type": "object", "additionalProperties": False}, {"type": "object"}, "additional-properties-opened"),
            ({"type": "object"}, {"type": "object", "additionalProperties": typed}, "type-narrowed"),
            ({"type": "object", "additionalProperties": typed}, {"type": "object"}, "type-widened"),
            ({"type": "object", "additionalProperties": typed}, {"type": "object", "additionalProperties": {"type": "integer"}}, "type-narrowed"),
            ({"type": "object", "additionalProperties": typed}, {"type": "object", "additionalProperties": False}, "additional-properties-closed"),
            ({"type": "object", "additionalProperties": {}}, {"type": "object"}, None),
            ({"type": "array"}, {"type": "array", "items": typed}, "type-narrowed"),
            ({"type": "array", "items": typed}, {"type": "array"}, "type-widened"),
            ({"type": "array", "items": typed}, {"type": "array", "items": {"type": "integer"}}, "type-narrowed"),
            ({"type": "array", "items": typed}, {"type": "array", "items": typed}, None),
        ]:
            found = diff(obj({"f": old}), obj({"f": new}))
            kinds = [k for _, k, _ in found if k != "type-widened" or expected == "type-widened"]
            self.assertEqual(kinds, [expected] if expected else [], (old, new, found))

    def test_union_variants_are_matched_by_tag_not_position(self):
        def variant(tag, **props):
            return obj({"type": {"const": tag}, **props})

        old = {"oneOf": [variant("a"), variant("b", size={"type": "integer"}), variant("gone")]}
        new = {"oneOf": [variant("b", size={"type": "string"}), variant("new"), variant("a")]}
        self.assertEqual(
            diff(old, new),
            [
                ("/variants/type=\"b\"/properties/size", "type-narrowed", "breaking"),
                ("/variants/type=\"b\"/properties/size", "type-widened", "additive"),
                ("/variants/type=\"gone\"", "variant-removed", "breaking"),
                ("/variants/type=\"new\"", "variant-added", "additive"),
            ],
        )

    def test_union_variants_without_a_tag_get_a_stable_key(self):
        branches = [
            obj({"jsonb": {"type": "string"}}),
            {"type": "boolean"},
            {"type": "boolean"},
            {"const": "auto map"},
            {"$ref": "#/$defs/Missing"},
            7,
            {"description": "?"},
        ]
        keys = list(sb.keyed_branches(branches, {}))
        self.assertEqual(
            keys,
            ["key:jsonb", "type:boolean", "type:boolean'", 'const:"auto_map"', "index:4", "index:5", "index:6"],
        )
        old = {"anyOf": [{"type": "boolean"}, obj({"a": {"type": "string"}})]}
        self.assertEqual(diff(old, {"type": "boolean"}), [("", "shape-changed", "breaking")])
        self.assertEqual(diff({"type": "boolean"}, old), [("", "shape-changed", "breaking")])

    def test_refs_are_expanded_so_a_renamed_definition_is_not_a_difference(self):
        old = obj({"a": {"$ref": "#/$defs/Old"}}, **{"$defs": {"Old": obj({"x": {"type": "string"}})}})
        new = obj({"a": {"$ref": "#/$defs/New~1Name"}}, **{"$defs": {"New/Name": obj({"x": {"type": "string"}})}})
        self.assertEqual(diff(old, new), [])
        new["$defs"]["New/Name"]["properties"]["x"]["type"] = "integer"
        self.assertEqual(
            diff(old, new),
            [("/properties/a/properties/x", "type-narrowed", "breaking"), ("/properties/a/properties/x", "type-widened", "additive")],
        )

    def test_recursive_and_broken_refs_terminate(self):
        tree = obj({"children": {"type": "array", "items": {"$ref": "#"}}})
        self.assertEqual(diff(tree, json.loads(json.dumps(tree))), [])
        loop = {"$ref": "#/$defs/A", "$defs": {"A": {"$ref": "#/$defs/A"}}}
        self.assertEqual(diff(loop, json.loads(json.dumps(loop))), [])
        for ref in ("#/$defs/Missing", "other.json#/x", "#/$defs/A/deeper"):
            broken = obj({"a": {"$ref": ref}}, **{"$defs": {"A": 1}})
            self.assertEqual(diff(broken, json.loads(json.dumps(broken))), [])
        nullable = {"anyOf": [{"$ref": "#"}, {"type": "null"}]}
        self.assertEqual(diff(nullable, json.loads(json.dumps(nullable))), [])

    def test_a_changed_default_is_behavioural(self):
        old = obj({"a": {"type": "integer", "default": 1}, "b": {"default": 1}, "c": {"type": "integer"}})
        new = obj({"a": {"type": "integer", "default": 2}, "b": {"default": 2}, "c": {"type": "integer", "default": 0}})
        self.assertEqual(
            diff(old, new),
            [
                ("/properties/a", "default-changed", "behavioural"),
                ("/properties/b", "default-changed", "behavioural"),
                ("/properties/c", "default-changed", "behavioural"),
            ],
        )


class AcceptedTest(unittest.TestCase):
    def test_entries_parse_and_the_root_pointer_is_a_dash(self):
        text = f"# header\n\n{TAG} source:x /properties/a property-removed  # dropped in 2.0\n{TAG} sink:y - target-removed # gone\n"
        accepted, problems = sb.parse_accepted(text, TAG)
        self.assertEqual(problems, [])
        self.assertEqual(accepted, {("source:x", "/properties/a", "property-removed"), ("sink:y", "", "target-removed")})

    def test_a_missing_reason_a_malformed_line_and_a_stale_tag_are_refused(self):
        text = (
            f"{TAG} source:x /properties/a property-removed\n"
            f"{TAG} source:x property-removed  # three fields\n"
            "faucet-cli-v1.0.0 source:x /properties/a property-removed  # old\n"
        )
        accepted, problems = sb.parse_accepted(text, TAG)
        self.assertEqual(len(problems), 3)
        self.assertIn("line 1: an entry needs a `# reason`", problems[0])
        self.assertIn("line 2: expected", problems[1])
        self.assertIn("line 3: entry is for baseline `faucet-cli-v1.0.0`", problems[2])


class RunTest(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root)
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.email", "test@example.invalid")
        self.git("config", "user.name", "test")
        self.git("config", "commit.gpgsign", "false")
        self.git("config", "tag.gpgsign", "false")
        self.write("README", "x\n")
        self.commit("init")

    def git(self, *args):
        done = subprocess.run(["git", *args], cwd=self.root, capture_output=True, text=True)
        self.assertEqual(done.returncode, 0, done.stderr)
        return done.stdout.strip()

    def write(self, rel, text):
        path = os.path.join(self.root, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as f:
            f.write(text)

    def snapshot(self, target, schema):
        self.write(f"schemas/targets/{target}.json", json.dumps(schema, indent=2) + "\n")

    def commit(self, message):
        self.git("add", "-A")
        self.git("commit", "-q", "--no-verify", "-m", message)
        return self.git("rev-parse", "HEAD")

    def run_it(self, *argv):
        args = sb.parser().parse_args(list(argv))
        out, err = io.StringIO(), io.StringIO()
        code = sb.run(args, self.root, out, err)
        return code, out.getvalue(), err.getvalue()

    def release(self, schema):
        self.snapshot("source/x", schema)
        self.commit("release")
        self.git("tag", TAG)

    def test_the_change_that_introduces_the_snapshots_is_skipped_with_a_notice(self):
        self.git("tag", TAG)
        base = self.git("rev-parse", "HEAD")
        self.snapshot("source/x", obj({"a": {"type": "string"}}))
        code, out, err = self.run_it("--baseline-ref", TAG, "--fallback-ref", base)
        self.assertEqual((code, err), (0, ""))
        self.assertIn(f"no baseline snapshots at `{TAG}` or `{base}`; classifier skipped", out)
        code, out, _ = self.run_it("--baseline-ref", TAG)
        self.assertEqual(code, 0)
        self.assertIn(f"no baseline snapshots at `{TAG}`; classifier skipped", out)

    def test_before_a_release_carries_them_the_pull_request_base_is_the_baseline(self):
        self.git("tag", TAG)
        self.snapshot("source/x", obj({"a": {"type": "string"}}))
        base = self.commit("snapshots land")
        self.snapshot("source/x", obj({}))
        code, out, _ = self.run_it("--baseline-ref", TAG, "--fallback-ref", base)
        self.assertEqual(code, 1)
        self.assertIn(f"compared schemas/targets with `{base}`", out)
        self.assertIn("breaking: source:x /properties/a: property-removed", out)

    def test_an_unreadable_baseline_is_an_error(self):
        self.snapshot("source/x", obj({}))
        code, out, err = self.run_it("--baseline-ref", "faucet-cli-v0.0.0")
        self.assertEqual((code, out), (2, ""))
        self.assertIn("cannot read baseline `faucet-cli-v0.0.0`", err)
        self.git("tag", TAG)
        code, _, err = self.run_it("--baseline-ref", TAG, "--fallback-ref", "0" * 40)
        self.assertEqual(code, 2)
        self.assertIn("cannot read baseline", err)

    def test_malformed_snapshots_are_errors_naming_the_file(self):
        self.write("schemas/targets/source/x.json", "{ nope")
        self.commit("bad")
        self.git("tag", TAG)
        code, _, err = self.run_it("--baseline-ref", TAG)
        self.assertEqual(code, 2)
        self.assertIn("schemas/targets/source/x.json", err)
        self.git("tag", "-d", TAG)
        self.git("tag", TAG, "HEAD~1")
        code, _, err = self.run_it("--baseline-ref", TAG)
        self.assertEqual(code, 2)
        self.assertIn("x.json is not JSON", err)

    def test_additive_changes_pass(self):
        self.release(obj({"a": {"type": "string"}}))
        self.snapshot("source/x", obj({"a": {"type": "string", "description": "A."}, "b": {"type": "integer"}}))
        self.snapshot("sink/y", obj({}))
        code, out, err = self.run_it("--baseline-ref", TAG)
        self.assertEqual((code, err), (0, ""))
        self.assertIn("2 difference(s)", out)
        self.assertIn("additive: sink:y /: target-added", out)
        self.assertIn("additive: source:x /properties/b: property-added", out)

    def test_a_breaking_change_fails_until_it_is_accepted(self):
        self.release(obj({"a": {"type": "string"}, "b": {"type": "string"}}))
        self.snapshot("source/x", obj({"b": {"type": "string"}}))
        code, out, _ = self.run_it("--baseline-ref", TAG)
        self.assertEqual(code, 1)
        line = f"{TAG} source:x /properties/a property-removed  # <reason>"
        self.assertIn("1 breaking change(s) are not accepted", out)
        self.assertIn(line, out)
        self.write("schemas/breaking-accepted.txt", "# accepted\n" + line.replace("<reason>", "dropped in 2.0") + "\n")
        code, out, err = self.run_it("--baseline-ref", TAG)
        self.assertEqual((code, err), (0, ""))
        self.assertIn("breaking (accepted): source:x /properties/a", out)

    def test_removing_every_snapshot_is_breaking(self):
        self.release(obj({}))
        shutil.rmtree(os.path.join(self.root, "schemas"))
        code, out, _ = self.run_it("--baseline-ref", TAG)
        self.assertEqual(code, 1)
        self.assertIn(f"{TAG} source:x - target-removed  # <reason>", out)

    def test_a_stale_accepted_entry_fails_even_without_differences(self):
        self.release(obj({}))
        self.write("schemas/breaking-accepted.txt", "faucet-cli-v1.0.0 source:x - target-removed  # old\n")
        code, out, err = self.run_it("--baseline-ref", TAG)
        self.assertEqual(code, 1)
        self.assertIn("0 difference(s)", out)
        self.assertIn("schemas/breaking-accepted.txt: line 1: entry is for baseline `faucet-cli-v1.0.0`", err)

    def test_report_only_never_fails_on_differences(self):
        self.release(obj({"a": {"type": "string"}}))
        self.snapshot("source/x", obj({}))
        code, out, _ = self.run_it("--baseline-ref", TAG, "--report-only")
        self.assertEqual(code, 0)
        self.assertIn("breaking: source:x /properties/a: property-removed", out)

    def test_json_output_lists_differences_and_what_is_not_accepted(self):
        self.release(obj({"a": {"type": "string"}}))
        self.snapshot("source/x", obj({"c": {"type": "string"}}))
        code, out, _ = self.run_it("--baseline-ref", TAG, "--json")
        doc = json.loads(out)
        self.assertEqual(code, 1)
        self.assertEqual(doc["baseline"], TAG)
        self.assertEqual([d["kind"] for d in doc["differences"]], ["property-removed", "property-added"])
        self.assertEqual([d["pointer"] for d in doc["unaccepted"]], ["/properties/a"])
        self.assertEqual(doc["problems"], [])

    def test_the_committed_accepted_file_parses(self):
        text = sb.read(os.path.join(HERE, "..", "schemas", "breaking-accepted.txt"))
        accepted, problems = sb.parse_accepted(text, TAG)
        self.assertEqual((accepted, problems), (set(), []))

    def test_main_reads_the_command_line(self):
        self.release(obj({}))
        script = os.path.join(HERE, "schema-breaking.py")
        done = subprocess.run(
            ["python3", "-I", script, "--baseline-ref", TAG], cwd=self.root, capture_output=True, text=True
        )
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("0 difference(s)", done.stdout)
        self.assertIsInstance(sb.parser(), argparse.ArgumentParser)


if __name__ == "__main__":
    unittest.main()
