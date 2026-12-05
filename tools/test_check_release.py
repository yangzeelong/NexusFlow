import re
import unittest

import check_release


class SemVerPatternTest(unittest.TestCase):
    def test_accepts_release_and_prerelease_versions(self):
        for version in ("2.0.0", "2.0.0-preview.1", "2.0.0-rc.1", "1.2.3-alpha.1"):
            with self.subTest(version=version):
                self.assertIsNotNone(re.fullmatch(check_release.VERSION_PATTERN, version))

    def test_rejects_malformed_prerelease_suffixes(self):
        for version in (
            "2.0.0-",
            "2.0.0-..",
            "2.0.0-preview.",
            "2.0.0-preview..1",
            "2.0.0-preview.01",
            "2.0.0-01",
            "v2.0.0",
            "2.0",
        ):
            with self.subTest(version=version):
                self.assertIsNone(re.fullmatch(check_release.VERSION_PATTERN, version))

    def test_prereleases_sort_before_the_final_release(self):
        self.assertLess(
            check_release.version_key("2.0.0-preview.1"),
            check_release.version_key("2.0.0-rc.1"),
        )
        self.assertLess(
            check_release.version_key("2.0.0-rc.1"),
            check_release.version_key("2.0.0"),
        )


if __name__ == "__main__":
    unittest.main()
