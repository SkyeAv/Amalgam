"""Offline publication regression tests using synthetic edge-first parquet tables."""

import hashlib
import json
import shutil
import tempfile
import unittest
import uuid as uuidlib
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
        self.repo = Path(__file__).resolve().parents[1]
        self.run_dir = self.root / "run"
        self.run_dir.mkdir()
        (self.root / "config").mkdir()
        for name in ("graph.yaml", "ontology.yaml", "transforms.yaml", "text.yaml", "taxa.yaml", "predicates.yaml"):
            shutil.copyfile(self.repo / "config" / name, self.root / "config" / name)
        self.source = {"id": "test", "sha256": "a" * 64, "license": "CC0-1.0",
                       "attribution": "Test author", "license_url": "https://example.org/license"}
        (self.root / "config/sources.yaml").write_text(yaml.safe_dump({"sources": [self.source]}))
        model_bytes = b"fixture model"
        (self.root / "config/biolink-model-4.4.6.yaml").write_bytes(model_bytes)
        (self.root / "config/model.yaml").write_text(yaml.safe_dump({
            "path": "biolink-model-4.4.6.yaml", "version": "4.4.6",
            "sha256": hashlib.sha256(model_bytes).hexdigest(),
        }))
        (self.root / "config/biolink-model.LICENSE").write_text("fixture")
        (self.root / "LICENSE").write_text("fixture PolyForm license")
        (self.run_dir / "LICENSE.md").write_text("fixture PolyForm license")
        (self.run_dir / "NOTICES.md").write_text("Test author")
        (self.run_dir / "vertex-ids.tsv").write_text("VERTEX_ID\tKIND\tKEY\tNAME\n")
        (self.run_dir / "conflicts.tsv").write_text("LEVEL\tCATEGORY\tTAXON\tVALUE\tNAME_KEY\n")
        self.graph = yaml.safe_load((self.root / "config/graph.yaml").read_text(encoding="utf-8"))
        self.ontology = yaml.safe_load((self.root / "config/ontology.yaml").read_text(encoding="utf-8"))
        self.selected_taxa = yaml.safe_load(
            (self.repo / "config/taxa.yaml").read_text(encoding="utf-8"))["taxon_allowlist"][:25]
        self.manifest = {"stages": [], "extra": {
            "test.sha256": "a" * 64, "test.license": "CC0-1.0", "model_version": "4.4.6",
            "taxa_selection": ",".join(self.selected_taxa)}}
        self.write_tables()
        self.write_manifest()

    def write_rows(self, table, filename, rows):
        declaration = next(o for o in self.graph["outputs"] if o["name"] == table)
        arrays = {}
        for column in declaration["columns"]:
            name = column["name"]
            arrays[name] = pa.array([row.get(name) for row in rows],
                                    type=pa.int32() if column["type"] == "int" else pa.string())
        directory = self.run_dir / table
        directory.mkdir(exist_ok=True)
        schema = pa.schema([
            pa.field(c["name"], pa.int32() if c["type"] == "int" else pa.string(), nullable=c["nullable"])
            for c in declaration["columns"]
        ])
        pq.write_table(pa.table(arrays, schema=schema), directory / filename)
        return len(rows)

    def write_tables(self):
        uuid = "eb7981fc-d84e-592b-91f4-96a31973f3fe"
        for predicate in self.ontology["predicates"]:
            pid, name, kind = predicate["id"], predicate["name"], predicate["kind"]
            if kind == "relation":
                row = {"SUBJECT_ID": uuid, "PREDICATE_ID": pid, "OBJECT_ID": uuid,
                       "CATEGORY_ID": None, "TAXON_ID": None}
                if name == "has-category":
                    row.update(OBJECT_ID=None, CATEGORY_ID=1)
                elif name in ("in-taxon", "never-in-taxon"):
                    row.update(OBJECT_ID=None, TAXON_ID=1)
                self.write_rows("relations", name + ".parquet", [row])
            else:
                self.write_rows("attributes", name + ".parquet", [{
                    "SUBJECT_ID": uuid, "PREDICATE_ID": pid, "VALUE": "name", "L1": "name", "L2": None}])
        categories = [{"ID": c["id"], "VERTEX_ID": uuid, "NAME": c["name"], "DEFINITION": c["definition"]}
                      for c in self.ontology["classes"]]
        predicates = [{"ID": p["id"], "VERTEX_ID": uuid, "NAME": p["name"], "KIND": p["kind"],
                       "DEFINITION": p["definition"]} for p in self.ontology["predicates"]]
        namespace = uuidlib.UUID(self.graph["vertex_id"]["namespace"])
        taxa = [{"ID": i, "VERTEX_ID": str(uuidlib.uuid5(namespace, "taxon\0" + curie)),
                 "NAME": f"Taxon {i}", "RANK": "species"}
                for i, curie in enumerate(self.selected_taxa, start=1)]
        counts = {"relations": 25, "attributes": 3,
                  "categories": self.write_rows("categories", "categories.parquet", categories),
                  "predicates": self.write_rows("predicates", "predicates.parquet", predicates),
                  "taxa": self.write_rows("taxa", "taxa.parquet", taxa)}
        self.manifest["stages"] = [{"name": name, "rows": counts[name]} for name in TABLES]

    def write_manifest(self):
        (self.run_dir / "run_manifest.json").write_text(json.dumps(self.manifest))

    def test_complete_graph(self):
        staging = self.root / "staging"
        files = prepare(self.run_dir, staging, self.root)
        self.assertEqual(len([f for f in files if f.endswith(".parquet")]), 31)
        self.assertIn("relations/subclass-of.parquet", files)
        self.assertIn("attributes/has-name.parquet", files)
        self.assertIn("categories/categories.parquet", files)
        self.assertIn("vertex-ids.tsv", files)
        card_text = (staging / "README.md").read_text()
        card = yaml.safe_load(card_text.split("---", 2)[1])
        self.assertEqual([c["config_name"] for c in card["configs"]], list(TABLES))
        self.assertEqual(card["license_name"], "polyform-noncommercial-1.0.0")
        self.assertIn("complete final graph is licensed", card_text)
        relation_config = next(c for c in card["configs"] if c["config_name"] == "relations")
        self.assertIn({"split": "subclass_of", "path": "relations/subclass-of.parquet"}, relation_config["data_files"])
        with self.assertRaisesRegex(ValueError, "fresh directory"):
            prepare(self.run_dir, staging, self.root)

    def test_taxa_dictionary_must_match_tablassert_order(self):
        path = self.run_dir / "taxa/taxa.parquet"
        rows = pq.read_table(path).to_pylist()
        rows[0]["VERTEX_ID"] = rows[1]["VERTEX_ID"]
        self.write_rows("taxa", "taxa.parquet", rows)
        with self.assertRaisesRegex(ValueError, "taxon dictionary differs"):
            prepare(self.run_dir, self.root / "staging", self.root)

    def test_run_taxa_selection_must_match_config(self):
        self.manifest["extra"]["taxa_selection"] = "NCBITaxon:9606"
        self.write_manifest()
        with self.assertRaisesRegex(ValueError, "run taxon selection differs"):
            prepare(self.run_dir, self.root / "staging", self.root)

    def test_split_names(self):
        self.assertEqual(split_name("relations/subclass-of.parquet"), "subclass_of")
        self.assertEqual(split_name("attributes/has-name.parquet"), "has_name")
        with self.assertRaises(ValueError):
            split_name("relations/not valid.parquet")

    def test_bad_count(self):
        self.manifest["stages"][0]["rows"] += 1
        self.write_manifest()
        with self.assertRaisesRegex(ValueError, "row count mismatch"):
            prepare(self.run_dir, self.root / "staging", self.root)
        self.assertFalse((self.root / "staging").exists())

    def test_inventory_mismatch(self):
        (self.run_dir / "relations/has-category.parquet").unlink()
        with self.assertRaisesRegex(ValueError, "inventory mismatch"):
            prepare(self.run_dir, self.root / "staging", self.root)

    def test_unreviewed_source(self):
        self.manifest["extra"]["rogue.sha256"] = "b" * 64
        self.write_manifest()
        with self.assertRaisesRegex(ValueError, "inventory"):
            prepare(self.run_dir, self.root / "staging", self.root)

    def test_model_version_must_match_run(self):
        self.manifest["extra"]["model_version"] = "4.4.4"
        self.write_manifest()
        with self.assertRaisesRegex(ValueError, "model version"):
            prepare(self.run_dir, self.root / "staging", self.root)

    def test_license_must_be_unmodified(self):
        (self.run_dir / "LICENSE.md").write_text("changed")
        with self.assertRaisesRegex(ValueError, "unmodified"):
            prepare(self.run_dir, self.root / "staging", self.root)

    def test_physical_nullability_must_match_declaration(self):
        path = self.run_dir / "relations/has-category.parquet"
        table = pq.read_table(path)
        nullable = pa.schema([pa.field(f.name, f.type, nullable=True) for f in table.schema])
        pq.write_table(pa.table({name: table.column(name) for name in table.column_names}, schema=nullable), path)
        with self.assertRaisesRegex(ValueError, "schema mismatch"):
            prepare(self.run_dir, self.root / "staging", self.root)


if __name__ == "__main__":
    unittest.main()
