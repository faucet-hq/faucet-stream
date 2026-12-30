"""Unit tests for release-plan.py (#1168 R181, R184, R206, R382).

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import contextlib
import importlib.util
import io
import json
import unittest
from pathlib import Path

HERE = Path(__file__).parent
_spec = importlib.util.spec_from_file_location("release_plan", HERE / "release-plan.py")
rp = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rp)

IMAGE = "ghcr.io/faucet-hq/faucet-stream"
SHA = "0123456789abcdef0123456789abcdef01234567"


def rel(tag, pre=False, draft=False):
    return {"tagName": tag, "isPrerelease": pre, "isDraft": draft}


class ImageTags(unittest.TestCase):
    def tags(self, profile, release, published):
        return rp.image_tags(IMAGE, profile, release, SHA, published)

    def test_the_newest_release_gets_floating_tags(self):
        published = [rel("faucet-cli-v1.1.0"), rel("faucet-cli-v1.2.0")]
        self.assertEqual(self.tags("full", "1.2.0", published),
                         [f"{IMAGE}:1.2.0-full", f"{IMAGE}:1.2.0", f"{IMAGE}:full", f"{IMAGE}:latest"])
        self.assertEqual(self.tags("core", "1.2.0", published), [f"{IMAGE}:1.2.0-core", f"{IMAGE}:core"])

    def test_a_full_page_with_no_stable_faucet_cli_release_fails_closed(self):
        page = [rel(f"other-crate-v1.0.{i}") for i in range(200)]
        with self.assertRaises(rp.PlanError):
            rp.image_tags(IMAGE, "full", "1.0.0", SHA, page)
        # Immutable tags need no guess; a pre-release never gets floating tags anyway.
        self.assertEqual(rp.image_tags(IMAGE, "core", "1.0.0-rc.1", SHA, page), [f"{IMAGE}:1.0.0-rc.1-core"])
        # A short page, or one that holds a stable release, still decides.
        self.assertIn(f"{IMAGE}:full", rp.image_tags(IMAGE, "full", "1.0.0", SHA, page[:5]))
        page[0] = rel("faucet-cli-v0.9.0")
        self.assertIn(f"{IMAGE}:full", rp.image_tags(IMAGE, "full", "1.0.0", SHA, page))

    def test_the_release_being_published_counts_as_published(self):
        self.assertIn(f"{IMAGE}:full", self.tags("full", "1.3.0", [rel("faucet-cli-v1.2.0")]))

    def test_an_older_release_published_after_a_newer_one_gets_no_floating_tags(self):
        published = [rel("faucet-cli-v1.1.0"), rel("faucet-cli-v1.2.0")]
        self.assertEqual(self.tags("full", "1.1.0", published), [f"{IMAGE}:1.1.0-full", f"{IMAGE}:1.1.0"])

    def test_a_release_candidate_is_not_newest_and_cannot_move_floating_tags(self):
        published = [rel("faucet-cli-v1.2.0"), rel("faucet-cli-v1.3.0-rc.1", pre=True)]
        self.assertIn(f"{IMAGE}:latest", self.tags("full", "1.2.0", published))
        self.assertEqual(self.tags("full", "1.3.0-rc.1", published), [f"{IMAGE}:1.3.0-rc.1-full", f"{IMAGE}:1.3.0-rc.1"])

    def test_a_prerelease_suffix_never_outranks_the_release(self):
        # `sort -V` would rank 1.2.0-rc.1 above 1.2.0; numeric semver does not.
        published = [rel("faucet-cli-v1.2.0-rc.1"), rel("faucet-cli-v1.2.0")]
        self.assertIn(f"{IMAGE}:full", self.tags("full", "1.2.0", published))

    def test_drafts_and_unpublished_releases_are_ignored(self):
        published = [rel("faucet-cli-v1.5.0", draft=True), rel("faucet-cli-v1.2.0")]
        self.assertIn(f"{IMAGE}:full", self.tags("full", "1.3.0", published))
        self.assertIn(f"{IMAGE}:latest", self.tags("full", "1.2.0", published))

    def test_other_crates_releases_are_ignored(self):
        published = [rel("faucet-core-v9.9.9"), rel("faucet-cli-v1.2.0")]
        self.assertIn(f"{IMAGE}:latest", self.tags("full", "1.2.0", published))

    def test_versions_compare_numerically(self):
        published = [rel("faucet-cli-v1.9.0"), rel("faucet-cli-v1.10.0")]
        self.assertEqual(self.tags("core", "1.9.0", published), [f"{IMAGE}:1.9.0-core"])
        self.assertIn(f"{IMAGE}:core", self.tags("core", "1.10.0", published))

    def test_a_manual_snapshot_gets_only_the_profile_sha_tag(self):
        self.assertEqual(self.tags("full", "", [rel("faucet-cli-v1.2.0")]), [f"{IMAGE}:full-{SHA[:12]}"])
        self.assertEqual(self.tags("cdc", "", []), [f"{IMAGE}:cdc-{SHA[:12]}"])


class ChartVersion(unittest.TestCase):
    def test_a_release_event_uses_the_release_for_both(self):
        self.assertEqual(rp.chart_version("release", "1.2.0", SHA, "1.1.0", False),
                         {"chart_version": "1.2.0", "app_version": "1.2.0"})

    def test_a_manual_release_with_an_identical_chart(self):
        self.assertEqual(rp.chart_version("workflow_dispatch", "1.2.0", SHA, "1.2.0", True),
                         {"chart_version": "1.2.0", "app_version": "1.2.0"})

    def test_a_manual_release_with_a_differing_chart_keeps_the_release_images_and_a_snapshot_chart(self):
        out = rp.chart_version("workflow_dispatch", "1.2.0", SHA, "1.1.0", False)
        self.assertEqual(out["app_version"], "1.2.0")
        self.assertEqual(out["chart_version"], f"1.1.0-g{SHA[:12]}")

    def test_a_plain_manual_push_points_at_the_image_it_pushed(self):
        out = rp.chart_version("workflow_dispatch", "", SHA, "1.1.0", False)
        self.assertEqual(out["app_version"], f"full-{SHA[:12]}")
        self.assertEqual(out["chart_version"], f"1.1.0-g{SHA[:12]}")

    def test_a_release_event_without_a_version_is_an_error(self):
        with self.assertRaises(rp.PlanError):
            rp.chart_version("release", "", SHA, "1.1.0", False)

    def test_the_pushed_tag_exists_in_the_image_tag_set(self):
        out = rp.chart_version("workflow_dispatch", "", SHA, "1.1.0", False)
        pushed = rp.image_tags(IMAGE, "full", "", SHA, [])
        self.assertIn(f"{IMAGE}:{out['app_version']}", pushed)


class BundleReadme(unittest.TestCase):
    def readme(self, app, ref):
        return rp.bundle_readme("ghcr.io", "faucet-hq", "faucet-hq/faucet-stream", "1.2.0", app, ref)

    def test_it_never_tells_you_to_build_from_the_bundle_dockerfile(self):
        text = self.readme("1.2.0", "faucet-cli-v1.2.0")
        self.assertNotIn("./Dockerfile", text)
        self.assertIn("git clone https://github.com/faucet-hq/faucet-stream", text)
        self.assertIn("git checkout faucet-cli-v1.2.0", text)

    def test_the_pull_line_uses_the_app_version(self):
        text = self.readme(f"full-{SHA[:12]}", SHA)
        self.assertIn(f"docker pull ghcr.io/faucet-hq/faucet-stream:full-{SHA[:12]}", text)
        self.assertIn(f"--set image.tag=full-{SHA[:12]}", text)
        self.assertIn(f"git checkout {SHA}", text)

    def test_the_chart_install_names_the_chart_version(self):
        self.assertIn("--version 1.2.0", self.readme("1.2.0", "faucet-cli-v1.2.0"))


class ReleaseFlags(unittest.TestCase):
    def flags(self, tag, published, prerelease=False, limit=200):
        return rp.release_flags(tag, prerelease, published, limit)

    def test_a_prerelease_is_never_latest(self):
        flags, _ = self.flags("faucet-cli-v1.3.0-rc.1", [rel("faucet-cli-v1.2.0")], prerelease=True)
        self.assertEqual(flags, ["--prerelease=true", "--draft=false", "--latest=false"])
        flags, _ = self.flags("faucet-cli-v1.3.0-rc.1", [])
        self.assertIn("--latest=false", flags)

    def test_the_highest_stable_release_is_marked_latest(self):
        flags, notice = self.flags("faucet-cli-v1.3.0", [rel("faucet-cli-v1.2.0")])
        self.assertEqual(flags, ["--prerelease=false", "--draft=false", "--latest"])
        self.assertEqual(notice, "")

    def test_the_first_release_after_the_change_with_no_prior_latest_is_marked_latest(self):
        flags, _ = self.flags("faucet-cli-v1.20.0", [rel("faucet-cli-v1.19.0"), rel("faucet-cli-v1.18.0")])
        self.assertIn("--latest", flags)

    def test_an_older_stable_tag_gets_no_latest_flag_at_all(self):
        flags, notice = self.flags("faucet-cli-v1.1.0", [rel("faucet-cli-v1.2.0")])
        self.assertEqual(flags, ["--prerelease=false", "--draft=false"])
        self.assertNotIn("--latest", " ".join(flags))
        self.assertIn("left as it is", notice)

    def test_drafts_and_prereleases_in_the_list_are_ignored(self):
        published = [rel("faucet-cli-v1.9.0", draft=True), rel("faucet-cli-v1.8.0", pre=True), rel("faucet-cli-v1.2.0")]
        self.assertIn("--latest", self.flags("faucet-cli-v1.3.0", published)[0])

    def test_the_tag_itself_in_the_list_is_counted_once(self):
        flags, _ = self.flags("faucet-cli-v1.3.0", [rel("faucet-cli-v1.3.0"), rel("faucet-cli-v1.2.0")])
        self.assertIn("--latest", flags)

    def test_a_legacy_crate_release_newer_than_the_cli_one_is_ignored(self):
        flags, _ = self.flags("faucet-cli-v1.3.0", [rel("faucet-core-v7.0.0"), rel("faucet-cli-v1.2.0")])
        self.assertIn("--latest", flags)

    def test_a_non_cli_tag_is_refused(self):
        with self.assertRaises(rp.PlanError):
            self.flags("faucet-core-v1.0.0", [])

    def test_a_full_page_without_any_stable_cli_release_fails_closed(self):
        page = [rel(f"faucet-core-v1.0.{i}") for i in range(200)]
        with self.assertRaises(rp.PlanError):
            self.flags("faucet-cli-v1.3.0", page)

    def test_a_full_page_with_a_stable_cli_release_is_decidable(self):
        page = [rel(f"faucet-core-v1.0.{i}") for i in range(199)] + [rel("faucet-cli-v1.2.0")]
        self.assertIn("--latest", self.flags("faucet-cli-v1.3.0", page)[0])

    def test_numeric_not_lexical_comparison(self):
        flags, _ = self.flags("faucet-cli-v1.9.0", [rel("faucet-cli-v1.10.0")])
        self.assertNotIn("--latest", flags)


class Cli(unittest.TestCase):
    def run_cli(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = rp.main(list(argv))
        return code, out.getvalue(), err.getvalue()

    def test_image_tags_prints_a_comma_separated_list(self):
        code, out, _ = self.run_cli("image-tags", "--image", IMAGE, "--profile", "core", "--release", "1.2.0",
                                    "--sha", SHA, "--published", json.dumps([rel("faucet-cli-v1.2.0")]))
        self.assertEqual(code, 0)
        self.assertEqual(out.strip(), f"{IMAGE}:1.2.0-core,{IMAGE}:core")

    def test_chart_version_prints_output_lines(self):
        code, out, _ = self.run_cli("chart-version", "--event", "workflow_dispatch", "--sha", SHA, "--app", "1.1.0")
        self.assertEqual(code, 0)
        self.assertEqual(out.splitlines(), [f"v=1.1.0-g{SHA[:12]}", f"app=full-{SHA[:12]}"])

    def test_release_flags_prints_one_line_and_a_notice_on_stderr(self):
        code, out, err = self.run_cli("release-flags", "--tag", "faucet-cli-v1.1.0", "--published",
                                      json.dumps([rel("faucet-cli-v1.2.0")]))
        self.assertEqual(code, 0)
        self.assertEqual(out.strip(), "--prerelease=false --draft=false")
        self.assertIn("::notice::", err)

    def test_a_bad_published_list_exits_non_zero(self):
        code, _, err = self.run_cli("release-flags", "--tag", "faucet-cli-v1.1.0", "--published", "not json")
        self.assertEqual(code, 2)
        self.assertIn("not JSON", err)

    def test_bundle_readme_prints_the_text(self):
        code, out, _ = self.run_cli("bundle-readme", "--registry", "ghcr.io", "--owner", "faucet-hq",
                                    "--repo", "faucet-hq/faucet-stream", "--chart-version", "1.2.0",
                                    "--app-version", "1.2.0", "--ref", "faucet-cli-v1.2.0")
        self.assertEqual(code, 0)
        self.assertIn("deployment bundle (v1.2.0)", out)


if __name__ == "__main__":
    unittest.main()
