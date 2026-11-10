"""Offline tests for the lossless int32 graph encoding and its HF staging contract."""

import json
import tempfile
import unittest
import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from compact_graph_hf import (
    CONFLICTS,
    VERTICES,
    convert,
    expected_inventory,
    prepare,
    tsv_batches,
    validate,
    validate_staging,
)
from publish_graph_hf import TYPES


def write_spark_tsv(stream, fieldnames, rows):
    """Write the Spark 4.0.1 wire shape exercised by ExportSuite, not Python's CSV dialect."""
    def encode(value):
        text = str(value)
        if any(char in text for char in '\t"\r\n'):
            return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'
        return text
    stream.write("\t".join(fieldnames) + "\n")
    for row in rows:
        stream.write("\t".join(encode(row[field]) for field in fieldnames) + "\n")


class CompactGraphTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.repo = Path(__file__).resolve().parents[1]
        self.namespace = uuid.UUID("162143c9-fcda-461a-8859-b1ac5d87a9d0")
        self.base_card = self.root / "base-card.md"
        self.base_card.write_text(
            "---\nlicense: other\nconfigs:\n"
            "  - config_name: relations\n    default: true\n"
            "    data_files: [{split: subclass_of, path: relations/subclass-of.parquet}]\n"
            "---\n\n# Amalgam\n",
            encoding="utf-8",
        )

    def tearDown(self):
        self.temp.cleanup()

    def vertex_id(self, kind, key):
        return str(uuid.uuid5(self.namespace, kind + "\0" + key))

    def make_baseline(self, entity_count=1000, name="baseline"):
        run = self.root / name
        run.mkdir()
        vertices = [
            {
                "VERTEX_ID": self.vertex_id("predicate", "has-category"),
                "KIND": "predicate",
                "KEY": "has-category",
                "NAME": "has-category",
            },
            {
                "VERTEX_ID": self.vertex_id("category", "Disease"),
                "KIND": "category",
                "KEY": "Disease",
                # Real dictionary display names may differ from the vertex audit and has-name literal.
                "NAME": self.vertex_id("category", "Disease"),
            },
            {
                "VERTEX_ID": self.vertex_id("taxon", "NCBITaxon:9606"),
                "KIND": "taxon",
                "KEY": "NCBITaxon:9606",
                "NAME": "Homo sapiens",
            },
        ]
        for index in range(entity_count):
            key = f"TEST:{index}"
            name = 'Entity "zero"\twith\\slash' if index == 0 else "Dmel\\CG18823" if index == 1 else f"Entity {index}"
            vertices.append({
                "VERTEX_ID": self.vertex_id("entity", key),
                "KIND": "entity",
                "KEY": key,
                "NAME": name,
            })
        vertices.sort(key=lambda row: (row["KIND"], row["KEY"]))
        entities = [row for row in vertices if row["KIND"] == "entity"]
        with (run / "vertex-ids.tsv").open("w", encoding="utf-8", newline="") as stream:
            write_spark_tsv(stream, ["VERTEX_ID", "KIND", "KEY", "NAME"], vertices)
        category = vertices[0]
        taxon = next(row for row in vertices if row["KIND"] == "taxon")
        ontology = yaml.safe_load((self.repo / "config/ontology.yaml").read_text(encoding="utf-8"))
        graph = yaml.safe_load((self.repo / "config/graph.yaml").read_text(encoding="utf-8"))
        for declaration in graph["outputs"]:
            family = declaration["name"]
            (run / family).mkdir()
            schema = pa.schema([
                pa.field(column["name"], TYPES[column["type"]], nullable=column["nullable"])
                for column in declaration["columns"]
            ])
            for predicate in ontology["predicates"]:
                if predicate["kind"] not in ({"relations": {"relation"}, "attributes": {"attribute"}}.get(family, set())):
                    continue
                name = predicate["name"]
                rows = []
                if name == "has-category":
                    for index, vertex in enumerate(vertices):
                        rows.append({
                            "SUBJECT_ID": vertex["VERTEX_ID"], "PREDICATE_ID": 1,
                            "CATEGORY_ID": 10 if vertex["KIND"] == "entity" else 1,
                        })
                elif name == "subclass-of" and len(entities) > 1:
                    rows.append({
                        "SUBJECT_ID": entities[0]["VERTEX_ID"], "PREDICATE_ID": 2,
                        "OBJECT_ID": entities[1]["VERTEX_ID"],
                    })
                elif name == "in-taxon":
                    rows.append({
                        "SUBJECT_ID": entities[0]["VERTEX_ID"], "PREDICATE_ID": 3, "TAXON_ID": 1,
                    })
                elif name == "has-name":
                    for vertex in vertices:
                        rows.append({
                            "SUBJECT_ID": vertex["VERTEX_ID"], "PREDICATE_ID": 125,
                            "VALUE": vertex["NAME"], "L1": vertex["NAME"].lower(), "L2": vertex["NAME"].lower(),
                        })
                elif name == "has-synonym":
                    rows.append({
                        "SUBJECT_ID": entities[0]["VERTEX_ID"], "PREDICATE_ID": 126,
                        "VALUE": "Alternate name", "L1": "alternate name", "L2": "alternate name",
                    })
                elif name == "has-definition":
                    rows.append({
                        "SUBJECT_ID": category["VERTEX_ID"], "PREDICATE_ID": 127,
                        "VALUE": "Disease definition", "L1": "disease definition", "L2": "disease definition",
                    })
                path = run / family / f"{name}.parquet"
                pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
            if family == "categories":
                pq.write_table(pa.Table.from_pylist([{
                    "ID": 10, "VERTEX_ID": category["VERTEX_ID"], "NAME": "Disease", "DEFINITION": "Disease definition",
                }], schema=schema), run / family / "categories.parquet")
            elif family == "predicates":
                predicate = next(row for row in vertices if row["KIND"] == "predicate")
                pq.write_table(pa.Table.from_pylist([{
                    "ID": 1, "VERTEX_ID": predicate["VERTEX_ID"], "NAME": "has-category",
                    "KIND": "relation", "DEFINITION": "Category definition",
                }], schema=schema), run / family / "predicates.parquet")
            elif family == "taxa":
                pq.write_table(pa.Table.from_pylist([{
                    "ID": 1, "VERTEX_ID": taxon["VERTEX_ID"], "NAME": "Homo sapiens", "RANK": "species",
                }], schema=schema), run / family / "taxa.parquet")
        with (run / "conflicts.tsv").open("w", encoding="utf-8", newline="") as stream:
            write_spark_tsv(stream, ["LEVEL", "CATEGORY", "TAXON", "VALUE", "NAME_KEY", "LOSER_KEY", "WINNER_ID"], [{
                "LEVEL": "l1", "CATEGORY": "Disease", "TAXON": "__NO_TAXON__",
                "VALUE": 'Conflict "value"\twith\\slash', "NAME_KEY": "entity 1", "LOSER_KEY": "TEST:loser",
                "WINNER_ID": entities[0]["VERTEX_ID"],
            }])
        manifest = {
            "stages": [],
            "extra": {
                "taxa_selection": "NCBITaxon:9606",
                "uuid_namespace": str(self.namespace),
                "model_version": "4.4.6",
            },
        }
        (run / "run_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        return run

    def rewrite(self, path, table):
        pq.write_table(table, path)

    def test_conversion_is_lossless_and_card_preserves_schema6(self):
        baseline = self.make_baseline()
        compact = self.root / "compact"
        convert(self.repo, baseline, compact, batch_size=64)
        # The converter must prove every value and reference before allowing an additive HF config.
        report = validate(self.repo, baseline, compact, batch_size=64)
        self.assertTrue(report["lossless"])
        self.assertEqual(len(list(compact.rglob("*.parquet"))), 33)
        self.assertEqual(len(expected_inventory(self.repo)), 31)
        vertex_table = pq.read_table(compact / VERTICES)
        self.assertEqual(vertex_table.schema.field("VERTEX_ID").type, pa.binary(16))
        self.assertEqual(vertex_table.schema.field("ID").type, pa.int32())
        self.assertEqual(vertex_table["ID"].to_pylist(), list(range(1, len(vertex_table) + 1)))
        first = vertex_table.slice(0, 1).to_pylist()[0]
        self.assertEqual(str(uuid.UUID(bytes=first["VERTEX_ID"])), self.vertex_id(first["KIND"], first["KEY"]))
        category = next(row for row in vertex_table.to_pylist() if row["KIND"] == "category")
        self.assertEqual(category["NAME"], self.vertex_id("category", "Disease"))
        self.assertEqual(pq.read_table(compact / "categories/categories.parquet")["NAME"].to_pylist(), ["Disease"])
        names = pq.read_table(compact / "attributes/has-name.parquet")["VALUE"].to_pylist()
        self.assertIn(self.vertex_id("category", "Disease"), names)
        self.assertIn('Entity "zero"\twith\\slash', names)
        self.assertIn("Dmel\\CG18823", names)
        self.assertIn('Conflict "value"\twith\\slash', pq.read_table(compact / CONFLICTS)["VALUE"].to_pylist())
        relation = pq.read_table(compact / "relations/in-taxon.parquet")
        self.assertEqual(relation.schema.field("SUBJECT_ID").type, pa.int32())
        self.assertEqual(relation.schema.field("OBJECT_ID").type, pa.int32())
        self.assertEqual(relation["OBJECT_ID"].null_count, 1)
        self.assertEqual(relation["TAXON_ID"].to_pylist(), [1])
        conflicts = pq.read_table(compact / CONFLICTS)
        self.assertEqual(conflicts.schema.field("WINNER_ID").type, pa.int32())
        manifest = json.loads((compact / "manifest.json").read_text(encoding="utf-8"))
        self.assertTrue(manifest["lossless"])
        self.assertLess(manifest["compact"]["total_bytes"], manifest["baseline"]["total_bytes"])
        staging = self.root / "staging"
        files = prepare(self.repo, baseline, compact, self.base_card, staging, batch_size=64)
        self.assertEqual(len(files), 35)
        self.assertEqual(len(validate_staging(staging)), 35)
        card = (staging / "README.md").read_text(encoding="utf-8")
        self.assertIn("fixed_size_binary[16]", card)
        self.assertIn("int32", card)
        metadata = yaml.safe_load(card.split("---\n", 2)[1])
        names = {config["config_name"] for config in metadata["configs"]}
        self.assertIn("relations", names)
        self.assertIn("compact_relations", names)
        self.assertIn("compact_vertices", names)
        self.assertIn("compact_conflicts", names)

    def test_spark_tsv_wire_format_preserves_unquoted_backslashes(self):
        path = self.root / "spark.tsv"
        path.write_text(
            "VALUE\n"
            "Dmel\\CG18823\n"
            '"Entity \\"zero\\"\twith\\\\slash"\n'
            '"tab\tback\\\\slash"\n'
            '"quote\\" back\\\\slash"\n'
            "backslash\\\n"
            '"line one\nline two"\n',
            encoding="utf-8",
        )
        expected = [
            "Dmel\\CG18823", 'Entity "zero"\twith\\slash', "tab\tback\\slash",
            'quote" back\\slash', "backslash\\", "line one\nline two",
        ]
        actual = [
            value
            for batch in tsv_batches(path, ["VALUE"], 2)
            for value in batch["VALUE"]
        ]
        self.assertEqual(actual, expected)

    def test_unknown_vertex_reference_fails(self):
        baseline = self.make_baseline(16)
        compact = self.root / "compact"
        convert(self.repo, baseline, compact)
        path = compact / "relations/has-category.parquet"
        rows = pq.read_table(path).to_pylist()
        rows[0]["SUBJECT_ID"] = 999999
        self.rewrite(path, pa.Table.from_pylist(rows, schema=pq.read_schema(path)))
        with self.assertRaisesRegex(ValueError, "unknown vertex ID"):
            validate(self.repo, baseline, compact)

    def test_null_mask_mismatch_fails(self):
        baseline = self.make_baseline(16)
        compact = self.root / "compact"
        convert(self.repo, baseline, compact)
        path = compact / "relations/in-taxon.parquet"
        schema = pq.read_schema(path)
        rows = pq.read_table(path).to_pylist()
        rows[0]["TAXON_ID"] = None
        self.rewrite(path, pa.Table.from_pylist(rows, schema=schema))
        with self.assertRaisesRegex(ValueError, "value mismatch|null"):
            validate(self.repo, baseline, compact)

    def test_literal_value_mismatch_fails(self):
        baseline = self.make_baseline(16)
        compact = self.root / "compact"
        convert(self.repo, baseline, compact)
        path = compact / "attributes/has-name.parquet"
        schema = pq.read_schema(path)
        rows = pq.read_table(path).to_pylist()
        rows[0]["VALUE"] = "corrupted"
        self.rewrite(path, pa.Table.from_pylist(rows, schema=schema))
        with self.assertRaisesRegex(ValueError, "value mismatch"):
            validate(self.repo, baseline, compact)

    def test_vertex_name_tamper_fails(self):
        baseline = self.make_baseline(16)
        compact = self.root / "compact"
        convert(self.repo, baseline, compact)
        path = compact / VERTICES
        schema = pq.read_schema(path)
        rows = pq.read_table(path).to_pylist()
        rows[0]["NAME"] = "corrupted vertex audit name"
        self.rewrite(path, pa.Table.from_pylist(rows, schema=schema))
        with self.assertRaisesRegex(ValueError, "vertex name mismatch"):
            validate(self.repo, baseline, compact)

    def test_dictionary_display_name_tamper_fails(self):
        baseline = self.make_baseline(16)
        compact = self.root / "compact"
        convert(self.repo, baseline, compact)
        path = compact / "categories/categories.parquet"
        schema = pq.read_schema(path)
        rows = pq.read_table(path).to_pylist()
        rows[0]["NAME"] = "corrupted dictionary display name"
        self.rewrite(path, pa.Table.from_pylist(rows, schema=schema))
        with self.assertRaisesRegex(ValueError, "value mismatch: categories/categories.parquet: NAME"):
            validate(self.repo, baseline, compact)

    def test_row_count_mismatch_fails(self):
        baseline = self.make_baseline(16)
        compact = self.root / "compact"
        convert(self.repo, baseline, compact)
        path = compact / "attributes/has-name.parquet"
        table = pq.read_table(path)
        self.rewrite(path, table.slice(0, table.num_rows - 1))
        with self.assertRaisesRegex(ValueError, "row count mismatch"):
            validate(self.repo, baseline, compact)

    def test_malformed_uuid_fails(self):
        baseline = self.make_baseline(16)
        lines = (baseline / "vertex-ids.tsv").read_text(encoding="utf-8").splitlines()
        fields = lines[1].split("\t")
        fields[0] = "not-a-uuid"
        lines[1] = "\t".join(fields)
        (baseline / "vertex-ids.tsv").write_text("\n".join(lines) + "\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "canonical UUID"):
            convert(self.repo, baseline, self.root / "compact")

    def test_unsorted_vertices_fail(self):
        baseline = self.make_baseline(16)
        lines = (baseline / "vertex-ids.tsv").read_text(encoding="utf-8").splitlines()
        lines[1], lines[2] = lines[2], lines[1]
        (baseline / "vertex-ids.tsv").write_text("\n".join(lines) + "\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "KIND,KEY"):
            convert(self.repo, baseline, self.root / "compact")

    def test_duplicate_vertex_uuid_fails(self):
        baseline = self.make_baseline(16)
        lines = (baseline / "vertex-ids.tsv").read_text(encoding="utf-8").splitlines()
        first = lines[1].split("\t")
        second = lines[2].split("\t")
        second[0] = first[0]
        lines[2] = "\t".join(second)
        (baseline / "vertex-ids.tsv").write_text("\n".join(lines) + "\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "duplicate vertex UUID"):
            convert(self.repo, baseline, self.root / "compact")

    def test_existing_output_fails(self):
        baseline = self.make_baseline(16)
        compact = self.root / "compact"
        compact.mkdir()
        with self.assertRaisesRegex(ValueError, "already exists"):
            convert(self.repo, baseline, compact)

    def test_prepare_rejects_non_smaller_payload(self):
        baseline = self.make_baseline(4)
        compact = self.root / "compact"
        convert(self.repo, baseline, compact)
        with self.assertRaisesRegex(ValueError, "smaller"):
            prepare(self.repo, baseline, compact, self.base_card, self.root / "staging")

    def test_wrong_uuid_physical_width_fails(self):
        baseline = self.make_baseline(16)
        compact = self.root / "compact"
        convert(self.repo, baseline, compact)
        path = compact / VERTICES
        rows = pq.read_table(path).to_pylist()
        schema = pa.schema([
            pa.field("ID", pa.int32(), nullable=False),
            pa.field("VERTEX_ID", pa.binary(8), nullable=False),
            pa.field("KIND", pa.string(), nullable=False),
            pa.field("KEY", pa.string(), nullable=False),
            pa.field("NAME", pa.string(), nullable=False),
        ])
        for row in rows:
            row["VERTEX_ID"] = row["VERTEX_ID"][:8]
        self.rewrite(path, pa.Table.from_pylist(rows, schema=schema))
        with self.assertRaisesRegex(ValueError, "schema mismatch"):
            validate(self.repo, baseline, compact)

    def test_staging_rejects_tampered_manifest(self):
        baseline = self.make_baseline()
        compact = self.root / "compact"
        convert(self.repo, baseline, compact)
        staging = self.root / "staging"
        prepare(self.repo, baseline, compact, self.base_card, staging)
        path = staging / "compact/manifest.json"
        manifest = json.loads(path.read_text(encoding="utf-8"))
        manifest["lossless"] = False
        path.write_text(json.dumps(manifest), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "validated smaller"):
            validate_staging(staging)

    def test_staging_rejects_card_path_mismatch(self):
        baseline = self.make_baseline()
        compact = self.root / "compact"
        convert(self.repo, baseline, compact)
        staging = self.root / "staging"
        prepare(self.repo, baseline, compact, self.base_card, staging)
        path = staging / "README.md"
        path.write_text(path.read_text(encoding="utf-8").replace(
            "compact/taxa/taxa.parquet", "compact/taxa/missing.parquet", 1), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "data_files differ"):
            validate_staging(staging)

    def test_prepare_revalidates_parquet_tamper(self):
        baseline = self.make_baseline()
        compact = self.root / "compact"
        convert(self.repo, baseline, compact)
        path = compact / "attributes/has-name.parquet"
        schema = pq.read_schema(path)
        rows = pq.read_table(path).to_pylist()
        rows[0]["VALUE"] = "tampered"
        self.rewrite(path, pa.Table.from_pylist(rows, schema=schema))
        with self.assertRaisesRegex(ValueError, "value mismatch|name mismatch|manifest payload"):
            prepare(self.repo, baseline, compact, self.base_card, self.root / "staging")

    def test_staging_rejects_parquet_tamper(self):
        baseline = self.make_baseline()
        compact = self.root / "compact"
        convert(self.repo, baseline, compact)
        staging = self.root / "staging"
        prepare(self.repo, baseline, compact, self.base_card, staging)
        path = staging / "compact/taxa/taxa.parquet"
        schema = pq.read_schema(path)
        rows = pq.read_table(path).to_pylist()
        rows[0]["NAME"] = "tampered"
        self.rewrite(path, pa.Table.from_pylist(rows, schema=schema))
        with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
            validate_staging(staging)

    def test_empty_tsv_fails_cleanly(self):
        baseline = self.make_baseline(16)
        (baseline / "vertex-ids.tsv").write_text("", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "TSV is empty"):
            convert(self.repo, baseline, self.root / "compact")

    def test_card_rejects_compact_config_collision(self):
        baseline = self.make_baseline()
        compact = self.root / "compact"
        convert(self.repo, baseline, compact)
        self.base_card.write_text(self.base_card.read_text(encoding="utf-8").replace(
            "config_name: relations", "config_name: compact_relations", 1), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "compact config"):
            prepare(self.repo, baseline, compact, self.base_card, self.root / "staging")


if __name__ == "__main__":
    unittest.main()
