"""Unit tests for packaged-includes.py with synthetic crates (#1168 R386).

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import importlib.util
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).parent
_spec = importlib.util.spec_from_file_location("packaged_includes", HERE / "packaged-includes.py")
pi = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pi)

PEM = "-----BEGIN PRIVATE KEY-----\n" + "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC96JIXrKdbPnoV" * 2 + "\n-----END PRIVATE KEY-----\n"


class Crate:
    def __init__(self, test, name="demo", manifest_extra=""):
        self.root = Path(test.tmp.name) / name
        self.root.mkdir(parents=True)
        (self.root / "Cargo.toml").write_text(f'[package]\nname = "{name}"\nversion = "1.0.0"\n{manifest_extra}\n')

    def write(self, rel, text):
        path = self.root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def check(self):
        return pi.check_crate(str(self.root / "Cargo.toml"))


class PackagedIncludes(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def test_targets_find_include_macros_and_path_attributes(self):
        found = pi.targets('const A: &str = include_str!("a.txt");\n#[path = "x/y.rs"]\nmod y;\nlet b = include_bytes!( "b.bin" );')
        self.assertEqual([t for _, t in found], ["a.txt", "x/y.rs", "b.bin"])
        self.assertEqual([line for line, _ in found], [1, 2, 4])

    def test_a_library_include_of_an_excluded_file_is_an_error(self):
        crate = Crate(self, manifest_extra='exclude = ["data/**"]')
        crate.write("data/x.txt", "x")
        crate.write("src/lib.rs", 'pub const X: &str = include_str!("../data/x.txt");\n')
        errors, _ = crate.check()
        self.assertEqual(len(errors), 1)
        self.assertIn("leaves data/x.txt out of the package", errors[0])

    def test_a_library_include_of_a_packaged_file_passes(self):
        crate = Crate(self)
        crate.write("data/x.txt", "x")
        crate.write("src/lib.rs", 'pub const X: &str = include_str!("../data/x.txt");\n')
        self.assertEqual(crate.check(), ([], []))

    def test_a_library_include_outside_the_crate_is_an_error(self):
        crate = Crate(self)
        crate.write("src/lib.rs", 'pub const X: &str = include_str!("../../shared/x.txt");\n')
        errors, _ = crate.check()
        self.assertEqual(len(errors), 1)
        self.assertIn("published build breaks", errors[0])

    def test_a_cfg_test_module_may_reach_outside_the_crate(self):
        crate = Crate(self)
        crate.write("src/lib.rs", '#[cfg(test)]\nmod tests {\n    const X: &str = include_str!("../../../shared/x.txt");\n}\n')
        errors, info = crate.check()
        self.assertEqual(errors, [])
        self.assertEqual(len(info), 1)

    def test_a_cfg_all_test_module_and_a_cfg_test_path_module_count_as_tests(self):
        crate = Crate(self)
        crate.write("src/lib.rs", '#[cfg(all(test, feature = "x"))]\nmod t {\n    const K: &str = include_str!("../../x.pem");\n}\n'
                                  '#[cfg(test)]\n#[path = "../../conformance/forwarding.rs"]\nmod forwarding;\n')
        errors, _ = crate.check()
        self.assertEqual(errors, [])

    def test_an_integration_test_outside_the_crate_is_informational(self):
        crate = Crate(self)
        crate.write("tests/t.rs", 'const S: &str = include_str!("../../../schemas/x.json");\n')
        errors, info = crate.check()
        self.assertEqual(errors, [])
        self.assertEqual(len(info), 1)

    def test_an_excluded_key_a_test_includes_is_informational(self):
        crate = Crate(self, manifest_extra='exclude = ["tests/fixtures/*.pem"]')
        crate.write("tests/fixtures/k.pem", PEM)
        crate.write("tests/t.rs", 'const K: &str = include_str!("fixtures/k.pem");\n')
        errors, info = crate.check()
        self.assertEqual(errors, [])
        self.assertIn("key material", info[0])

    def test_a_strict_crate_may_not_exclude_a_fixture_its_tests_include(self):
        crate = Crate(self, name="faucet-cli", manifest_extra='exclude = ["tests/fixtures/**"]')
        crate.write("tests/fixtures/g.txt", "golden")
        crate.write("tests/t.rs", 'const G: &str = include_str!("fixtures/g.txt");\n')
        errors, _ = crate.check()
        self.assertEqual(len(errors), 1)
        self.assertIn("a test needs tests/fixtures/g.txt", errors[0])

    def test_the_narrowed_cli_exclude_keeps_the_fixtures_and_drops_the_key(self):
        crate = Crate(self, name="faucet-cli", manifest_extra='exclude = ["tests/fixtures/*.pem"]')
        crate.write("tests/fixtures/g.txt", "golden")
        crate.write("tests/fixtures/k.pem", PEM)
        crate.write("tests/t.rs", 'const G: &str = include_str!("fixtures/g.txt");\nconst K: &str = include_str!("fixtures/k.pem");\n')
        errors, _ = crate.check()
        self.assertEqual(errors, [])

    def test_a_file_the_package_leaves_out_is_not_checked(self):
        crate = Crate(self, manifest_extra='exclude = ["scratch/**"]')
        crate.write("scratch/a.rs", 'const X: &str = include_str!("../../nowhere.txt");\n')
        self.assertEqual(crate.check(), ([], []))

    def test_an_unpublished_crate_is_skipped(self):
        crate = Crate(self, manifest_extra="publish = false")
        crate.write("src/lib.rs", 'const X: &str = include_str!("../../nowhere.txt");\n')
        self.assertEqual(crate.check(), ([], []))

    def test_the_real_cli_manifest_keeps_its_goldens_in_the_package(self):
        errors, _ = pi.check_crate(str(HERE.parent / "cli" / "Cargo.toml"))
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
