"""Offline publication regression tests using synthetic parquet tables."""

import json
import shutil
import tempfile
import unittest
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from publish_graph_hf import prepare, split_name, TABLES


class PublishGraphTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.run_dir = self.root / "run"
        self.run_dir.mkdir()
        (self.root / "config").mkdir()
        self.source = {"id": "test", "sha256": "a" * 64, "license": "CC0-1.0",
                       "attribution": "Test author", "license_url": "https://example.org/license"}
        (self.root / "config/sources.yaml").write_text(yaml.safe_dump({"sources": [self.source]}))
        outputs = []
        for name in TABLES:
            outputs.append({"name": name, "columns": [{"name": "ID", "type": "string", "nullable": False}]})
            (self.run_dir / name).mkdir()
            pq.write_table(pa.table({"ID": ["TEST:1"]}), self.run_dir / name / "test.parquet")
        (self.root / "config/graph.yaml").write_text(yaml.safe_dump({"outputs": outputs}))
        for name in ("predicates.yaml", "biolink-model.LICENSE"):
            (self.root / "config" / name).write_text("fixture")
        (self.root / "LICENSE").write_text("fixture license")
        self.manifest = {"stages": [{"name": n, "rows": 1} for n in TABLES],
                         "extra": {"test.sha256": "a" * 64, "test.license": "CC0-1.0"}}
        self.write_manifest()

    def write_manifest(self):
        (self.run_dir / "run_manifest.json").write_text(json.dumps(self.manifest))

    def test_complete_graph(self):
        staging = self.root / "staging"
        files = prepare(self.run_dir, staging, self.root)
        self.assertIn("nodes/test.parquet", files)
        card = yaml.safe_load((staging / "README.md").read_text().split("---", 2)[1])
        self.assertEqual([c["config_name"] for c in card["configs"]], list(TABLES))
        self.assertEqual(card["license_name"], "polyform-noncommercial-1.0.0")
        self.assertIn("Upstream content is not relicensed", (staging / "LICENSE.md").read_text())
        with self.assertRaisesRegex(ValueError, "fresh directory"):
            prepare(self.run_dir, staging, self.root)

    def test_biolink_prefix_is_removed_from_splits_not_values(self):
        (self.run_dir / "nodes/test.parquet").rename(self.run_dir / "nodes/biolink_gene.parquet")
        staging = self.root / "staging"
        files = prepare(self.run_dir, staging, self.root)
        self.assertIn("nodes/gene.parquet", files)
        self.assertNotIn("nodes/biolink_gene.parquet", files)
        self.assertEqual(pq.read_table(staging / "nodes/gene.parquet")["ID"][0].as_py(), "TEST:1")
        self.assertEqual(split_name("edges/biolink_subclass_of.parquet"), "subclass_of")

    def test_normalization_collision_fails(self):
        shutil.copyfile(self.run_dir / "nodes/test.parquet", self.run_dir / "nodes/biolink_test.parquet")
        self.manifest["stages"][0]["rows"] = 2
        self.write_manifest()
        with self.assertRaisesRegex(ValueError, "duplicate split"):
            prepare(self.run_dir, self.root / "staging", self.root)

    def test_bad_count(self):
        self.manifest["stages"][0]["rows"] = 2
        self.write_manifest()
        with self.assertRaisesRegex(ValueError, "row count mismatch"):
            prepare(self.run_dir, self.root / "staging", self.root)
        self.assertFalse((self.root / "staging").exists())

    def test_unreviewed_source(self):
        self.manifest["extra"]["rogue.sha256"] = "b" * 64
        self.write_manifest()
        with self.assertRaisesRegex(ValueError, "inventory"):
            prepare(self.run_dir, self.root / "staging", self.root)

    def test_wrong_hash(self):
        self.manifest["extra"]["test.sha256"] = "b" * 64
        self.write_manifest()
        with self.assertRaisesRegex(ValueError, "source mismatch"):
            prepare(self.run_dir, self.root / "staging", self.root)

    def test_wrong_schema(self):
        pq.write_table(pa.table({"ID": [1]}), self.run_dir / "nodes/test.parquet")
        with self.assertRaisesRegex(ValueError, "schema mismatch"):
            prepare(self.run_dir, self.root / "staging", self.root)


if __name__ == "__main__":
    unittest.main()
