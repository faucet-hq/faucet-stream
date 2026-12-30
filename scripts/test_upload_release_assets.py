"""Tests for upload-release-assets.sh with a fake `gh` (#1168 R209).

The fake keeps the "release" in a directory (FAKE_RELEASE) and logs each call.

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).parent / "upload-release-assets.sh"
BASH = shutil.which("bash")

FAKE_GH = r"""#!/usr/bin/env bash
echo "gh $*" >> "$FAKE_LOG"
[ "$1 $2" = "release view" ] && { ls "$FAKE_RELEASE"; exit 0; }
if [ "$1 $2" = "release download" ]; then
  name=""; dir=""
  while [ $# -gt 0 ]; do
    case "$1" in --pattern) name="$2"; shift ;; --dir) dir="$2"; shift ;; esac
    shift
  done
  cp "$FAKE_RELEASE/$name" "$dir/$name"; exit 0
fi
if [ "$1 $2" = "release upload" ]; then
  shift 3
  for a in "$@"; do
    case "$a" in --clobber) ;; *) cp "$a" "$FAKE_RELEASE/$(basename "$a")" ;; esac
  done
  exit 0
fi
exit 0
"""


@unittest.skipUnless(BASH, "needs bash")
class UploadAssetsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.release = root / "release"
        self.release.mkdir()
        self.files = root / "files"
        self.files.mkdir()
        self.log = root / "calls.log"
        self.log.write_text("")
        gh = root / "gh"
        gh.write_text(FAKE_GH)
        gh.chmod(0o755)
        self.gh = gh

    def put(self, directory, name, body):
        (directory / name).write_text(body)
        return str(directory / name)

    def run_upload(self, files, replace="false", via_source=False):
        env = dict(os.environ, GH=str(self.gh), TAG="faucet-cli-v1.0.0", REPLACE_ASSETS=replace,
                   FAKE_RELEASE=str(self.release), FAKE_LOG=str(self.log), RUNNER_TEMP=self.tmp.name)
        if via_source:
            cmd = [BASH, "-c", f'source "{SCRIPT}"; upload_assets "$@"', "x", *files]
        else:
            cmd = [BASH, str(SCRIPT), *files]
        return subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=60)

    def calls(self):
        return self.log.read_text()

    def test_missing_asset_is_uploaded(self):
        f = self.put(self.files, "a.tar.xz", "A")
        r = self.run_upload([f])
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertTrue((self.release / "a.tar.xz").exists())

    def test_identical_asset_with_a_regenerated_bundle_succeeds_without_uploading_the_bundle(self):
        self.put(self.release, "a.tar.xz", "A")
        self.put(self.release, "a.tar.xz.sigstore.json", "OLD BUNDLE")
        a = self.put(self.files, "a.tar.xz", "A")
        b = self.put(self.files, "a.tar.xz.sigstore.json", "NEW BUNDLE")
        r = self.run_upload([a, b])
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("provenance bundle for an unchanged asset", r.stdout)
        self.assertEqual((self.release / "a.tar.xz.sigstore.json").read_text(), "OLD BUNDLE")
        self.assertNotIn("release upload", self.calls())

    def test_a_changed_asset_fails_and_keeps_both_files(self):
        self.put(self.release, "a.tar.xz", "A")
        self.put(self.release, "a.tar.xz.sigstore.json", "OLD BUNDLE")
        a = self.put(self.files, "a.tar.xz", "CHANGED")
        b = self.put(self.files, "a.tar.xz.sigstore.json", "NEW BUNDLE")
        r = self.run_upload([a, b])
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("already has a different a.tar.xz", r.stdout)
        self.assertEqual((self.release / "a.tar.xz").read_text(), "A")
        self.assertEqual((self.release / "a.tar.xz.sigstore.json").read_text(), "OLD BUNDLE")

    def test_replace_mode_clobbers_asset_and_bundle(self):
        self.put(self.release, "a.tar.xz", "A")
        self.put(self.release, "a.tar.xz.sigstore.json", "OLD BUNDLE")
        a = self.put(self.files, "a.tar.xz", "CHANGED")
        b = self.put(self.files, "a.tar.xz.sigstore.json", "NEW BUNDLE")
        r = self.run_upload([a, b], replace="true")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("--clobber", self.calls())
        self.assertEqual((self.release / "a.tar.xz").read_text(), "CHANGED")
        self.assertEqual((self.release / "a.tar.xz.sigstore.json").read_text(), "NEW BUNDLE")

    def test_a_new_asset_and_its_bundle_are_uploaded_together(self):
        a = self.put(self.files, "b.zip", "B")
        b = self.put(self.files, "b.zip.sigstore.json", "BUNDLE")
        r = self.run_upload([a, b])
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertTrue((self.release / "b.zip").exists())
        self.assertTrue((self.release / "b.zip.sigstore.json").exists())

    def test_an_identical_asset_without_a_bundle_on_the_release_still_gets_its_bundle(self):
        self.put(self.release, "a.tar.xz", "A")
        a = self.put(self.files, "a.tar.xz", "A")
        b = self.put(self.files, "a.tar.xz.sigstore.json", "BUNDLE")
        r = self.run_upload([a, b])
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertTrue((self.release / "a.tar.xz.sigstore.json").exists())

    def test_a_bundle_whose_subject_is_not_in_the_batch_is_compared_byte_for_byte(self):
        self.put(self.release, "x.sigstore.json", "OLD")
        b = self.put(self.files, "x.sigstore.json", "NEW")
        r = self.run_upload([b])
        self.assertNotEqual(r.returncode, 0)

    def test_works_when_sourced(self):
        a = self.put(self.files, "c.txt", "C")
        r = self.run_upload([a], via_source=True)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertTrue((self.release / "c.txt").exists())

    def test_connector_export_and_the_host_job_use_this_script(self):
        text = (Path(__file__).parent.parent / ".github" / "workflows" / "release-binaries.yml").read_text()
        calls = [l for l in text.splitlines()
                 if "scripts/upload-release-assets.sh" in l and not l.lstrip().startswith("#")]
        self.assertEqual(len(calls), 2)
        self.assertNotIn("upload_assets() {", text)


if __name__ == "__main__":
    unittest.main()
