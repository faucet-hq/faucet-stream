"""Checks over documented commands and prerequisites (#1168 R384, R385).

Run: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs" / "site" / "src" / "content" / "docs"
INSTALLER = "faucet-cli-installer.sh"


def documents():
    yield ROOT / "README.md"
    yield from sorted(DOCS.rglob("*.md*"))


class InstallerCommand(unittest.TestCase):
    """R384: POSIX `sh` has no pipefail, so `curl | sh` runs an empty script after a failed download."""

    def test_no_document_pipes_the_installer_into_a_shell(self):
        bad = []
        for path in documents():
            text = path.read_text(errors="replace")
            # A command may continue over lines with a trailing backslash.
            joined = re.sub(r"\\\n\s*", " ", text)
            for line in joined.splitlines():
                if "curl" in line and re.search(r"\|\s*(sh|bash|zsh)\b", line) and "faucet" in line:
                    bad.append(f"{path.relative_to(ROOT)}: {line.strip()}")
        self.assertEqual(bad, [])

    def test_the_documented_command_downloads_then_runs(self):
        text = (ROOT / "README.md").read_text()
        self.assertRegex(text, rf"curl --proto '=https' --tlsv1\.2 -LsSf \S+{INSTALLER} -o {INSTALLER} && sh {INSTALLER}")
        for rel in ("getting-started/installation.md", "operations/pinning.md"):
            text = re.sub(r"\\\n\s*", " ", (DOCS / rel).read_text())
            self.assertRegex(text, rf"-o {INSTALLER} && sh {INSTALLER}", rel)


class LinuxPrerequisites(unittest.TestCase):
    """R385: the source-install prerequisites are CI's list, so the docs cannot drift from it."""

    def ci_packages(self):
        text = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
        lists = {
            tuple(sorted(m.group(1).split()))
            for m in re.finditer(r"scripts/ci_install\.py apt ((?:lib\S+-dev )[^\n]*cmake build-essential)", text)
        }
        self.assertTrue(lists, "no Kafka-build apt install found in ci.yml")
        return lists

    def test_the_installation_page_lists_the_apt_packages_ci_installs(self):
        page = (DOCS / "getting-started" / "installation.md").read_text()
        m = re.search(r"apt-get install ([^`\n]+)`", page)
        self.assertIsNotNone(m, "the installation page has no apt-get install line")
        documented = set(m.group(1).split())
        self.assertIn("libsasl2-dev", documented)
        for package_list in self.ci_packages():
            self.assertTrue(set(package_list) - {"build-essential", "cmake"} <= documented
                            and {"cmake", "build-essential"} <= documented,
                            f"the page omits CI's {package_list}")

    def test_the_other_platform_equivalents_are_named(self):
        page = (DOCS / "getting-started" / "installation.md").read_text()
        self.assertIn("cyrus-sasl-devel", page)
        self.assertIn("cyrus-sasl", page)


if __name__ == "__main__":
    unittest.main()
