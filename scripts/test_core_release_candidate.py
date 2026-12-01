import copy
import unittest

from scripts.core_release_candidate import candidate, release_config
from scripts.installation.release import IMAGES
from scripts.test_installation_release import manifest


class CoreReleaseCandidateTest(unittest.TestCase):
    def setUp(self):
        self.release = manifest()
        self.metadata = {name: {"containerimage.digest": "sha256:" + "a" * 64} for name in IMAGES}
        self.args = ("example/core", self.release["core_revision"], self.release["version"],
                     self.release["platform"])

    def test_candidate_uses_build_digests_for_installer_images(self):
        result = candidate(*self.args, self.metadata)
        self.assertEqual(result["images"]["backend"], "ghcr.io/example/core-backend@sha256:" + "a" * 64)
        self.assertEqual(result["images"]["edge"], "ghcr.io/example/core-edge@sha256:" + "a" * 64)
        self.assertEqual(result["images"]["postgres"], "ghcr.io/example/core-postgres@sha256:" + "a" * 64)
        self.assertEqual(result["core_revision"], self.release["core_revision"])

    def test_reviewed_predecessors_are_separate_and_require_exact_digests(self):
        edge, postgres = (self.release["images"][name] for name in ("edge", "postgres"))
        arm = "ghcr.io/example/core-postgres@sha256:" + "d" * 64
        config = dict(platform="linux/amd64", platforms=["linux/amd64", "linux/arm64"], edge=edge, postgres=postgres,
                      postgres_predecessors={"linux/amd64": [postgres], "linux/arm64": [arm]})
        self.assertEqual(release_config(config)["postgres_predecessors"]["linux/arm64"], [arm])
        config["postgres_predecessors"]["linux/arm64"] = [arm, arm]
        with self.assertRaisesRegex(ValueError, "reviewed PostgreSQL predecessors"):
            release_config(config)
        config["postgres_predecessors"]["linux/arm64"] = [arm.split("@")[0] + ":latest"]
        with self.assertRaisesRegex(ValueError, "reviewed PostgreSQL predecessors"):
            release_config(config)

    def test_invalid_or_incomplete_metadata_fails(self):
        for field, value in (("backend", {}), ("frontend", {"containerimage.digest": "sha256:bad"}),
                             ("cli", None)):
            metadata = copy.deepcopy(self.metadata)
            metadata[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                candidate(*self.args, metadata)
        metadata = copy.deepcopy(self.metadata)
        del metadata["postgres"]
        with self.assertRaises(ValueError):
            candidate(*self.args, metadata)
        with self.assertRaises(ValueError):
            candidate("example/../other", *self.args[1:], self.metadata)


if __name__ == "__main__":
    unittest.main()
