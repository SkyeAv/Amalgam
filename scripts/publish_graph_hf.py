"""Validate and stage the complete edge-first graph for Hugging Face.

Usage: uv run --with huggingface_hub --with pyarrow --with pyyaml python
scripts/publish_graph_hf.py RUN --prepare STAGING [--publish]
"""

import argparse
import hashlib
import json
import re
import shutil
import uuid as uuidlib
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

TABLES = ("relations", "attributes", "categories", "predicates", "taxa")
TYPES = {"string": pa.string(), "int": pa.int32()}
CONFIGS = ("sources.yaml", "graph.yaml", "model.yaml", "predicates.yaml",
           "ontology.yaml", "transforms.yaml", "text.yaml", "taxa.yaml", "biolink-model.LICENSE")


def split_name(path):
    """HF split identifiers use underscores; physical graph filenames use kebab-case."""
    name = Path(path).stem.replace("-", "_")
    if not re.fullmatch(r"[a-z][a-z0-9_]*", name):
        raise ValueError(f"invalid split name: {name}")
    return name


def prepare(run, staging, root):
    """Check run identity, exact inventories, Arrow types and footer counts before staging."""
    run, staging, root = map(Path, (run, staging, root))
    if staging.exists():
        raise ValueError("staging must be a fresh directory")
    manifest = json.loads((run / "run_manifest.json").read_text(encoding="utf-8"))
    sources = yaml.safe_load((root / "config/sources.yaml").read_text(encoding="utf-8"))["sources"]
    graph = yaml.safe_load((root / "config/graph.yaml").read_text(encoding="utf-8"))
    ontology = yaml.safe_load((root / "config/ontology.yaml").read_text(encoding="utf-8"))
    transforms = yaml.safe_load((root / "config/transforms.yaml").read_text(encoding="utf-8"))
    ordered_taxa = yaml.safe_load((root / "config/taxa.yaml").read_text(encoding="utf-8"))["taxon_allowlist"]
    if transforms["taxa"]["selection"] != "tablassert-experimental-taxa-order":
        raise ValueError("taxon selection must follow Tablassert experimental_taxa.yaml order")
    if transforms["taxa"]["limit"] != 25 or len(ordered_taxa) < 25:
        raise ValueError("exactly 25 ordered Tablassert taxa are required")
    selected_taxa = ordered_taxa[:25]
    if len(set(selected_taxa)) != 25:
        raise ValueError("selected Tablassert taxa must be distinct")
    if graph["schema_version"] != 6:
        raise ValueError("edge-first graph schema_version 6 is required")
    if graph["vertex_id"]["version"] != 5 or graph["vertex_id"]["truncate"]:
        raise ValueError("full UUIDv5 vertex identities are required")
    model_pin = yaml.safe_load((root / "config/model.yaml").read_text(encoding="utf-8"))
    model_file = root / "config" / model_pin["path"]
    if hashlib.sha256(model_file.read_bytes()).hexdigest() != model_pin["sha256"]:
        raise ValueError("Biolink model checksum mismatch")
    if ontology["model_version"] != model_pin["version"]:
        raise ValueError("ontology and Biolink versions differ")
    if manifest["extra"].get("model_version") != model_pin["version"]:
        raise ValueError("run Biolink model version differs from its pin")
    if manifest["extra"].get("taxa_selection") != ",".join(selected_taxa):
        raise ValueError("run taxon selection differs from the Tablassert-ordered allowlist")
    stages = {s["name"]: s["rows"] for s in manifest["stages"]}
    if set(stages) != set(TABLES) or any(n <= 0 for n in stages.values()):
        raise ValueError("incomplete graph manifest")
    if stages["categories"] != 19 or stages["predicates"] != 28 or stages["taxa"] != 25:
        raise ValueError("production dictionaries must contain 19 categories, 28 predicates and 25 taxa")
    expected_source_keys = {s["id"] + suffix for s in sources for suffix in (".sha256", ".license")}
    actual_source_keys = {k for k in manifest["extra"] if k.endswith((".sha256", ".license"))}
    if expected_source_keys != actual_source_keys:
        raise ValueError("run source inventory differs from reviewed source manifest")
    for source in sources:
        for field in ("sha256", "license"):
            if manifest["extra"].get(f"{source['id']}.{field}") != source[field]:
                raise ValueError(f"run source mismatch: {source['id']}.{field}")
    required = [root / "LICENSE", model_file, run / "LICENSE.md", run / "NOTICES.md",
                run / "vertex-ids.tsv", run / "conflicts.tsv",
                *(root / "config" / name for name in CONFIGS)]
    for path in required:
        if not path.is_file():
            raise ValueError(f"missing required file: {path}")
    if (run / "LICENSE.md").read_bytes() != (root / "LICENSE").read_bytes():
        raise ValueError("LICENSE.md is not the complete unmodified PolyForm text")

    expected_files = {
        "relations": {f"{p['name']}.parquet" for p in ontology["predicates"] if p["kind"] == "relation"},
        "attributes": {f"{p['name']}.parquet" for p in ontology["predicates"] if p["kind"] == "attribute"},
        "categories": {"categories.parquet"},
        "predicates": {"predicates.parquet"},
        "taxa": {"taxa.parquet"},
    }
    files = []
    configs = []
    for table in TABLES:
        declaration = next(o for o in graph["outputs"] if o["name"] == table)
        paths = sorted((run / table).glob("*.parquet"))
        if {p.name for p in paths} != expected_files[table]:
            raise ValueError(f"parquet inventory mismatch: {table}")
        count = 0
        splits = []
        for path in paths:
            if path.is_symlink() or not path.is_file():
                raise ValueError(f"invalid deliverable: {path}")
            split = split_name(path)
            if split in splits:
                raise ValueError(f"duplicate split after normalization: {table}/{split}")
            splits.append(split)
            parquet = pq.ParquetFile(path)
            expected = pa.schema([
                pa.field(c["name"], TYPES[c["type"]], nullable=c["nullable"])
                for c in declaration["columns"]
            ])
            if not parquet.schema_arrow.equals(expected):
                raise ValueError(f"schema mismatch: {path}")
            count += parquet.metadata.num_rows
            files.append(f"{table}/{path.name}")
        if count != stages[table]:
            raise ValueError(f"row count mismatch: {table}: {count} != {stages[table]}")
        if table == "taxa":
            namespace = uuidlib.UUID(graph["vertex_id"]["namespace"])
            expected_dictionary = [
                {"ID": index, "VERTEX_ID": str(uuidlib.uuid5(namespace, "taxon\0" + curie))}
                for index, curie in enumerate(selected_taxa, start=1)
            ]
            actual_dictionary = sorted(
                (row for path in paths for row in pq.read_table(path, columns=["ID", "VERTEX_ID"]).to_pylist()),
                key=lambda row: row["ID"],
            )
            if actual_dictionary != expected_dictionary:
                raise ValueError("taxon dictionary differs from the Tablassert-ordered allowlist")
        configs.append({"config_name": table, **({"default": True} if table == "relations" else {}),
                        "data_files": [{"split": split, "path": f"{table}/{path.name}"}
                                       for split, path in zip(splits, paths)]})

    metadata = {"pretty_name": "Amalgam", "license": "other",
                "license_name": "polyform-noncommercial-1.0.0", "license_link": "LICENSE.md",
                "configs": configs, "tags": ["biology", "biomedical", "knowledge-graph", "tigergraph"]}
    card = "---\n" + yaml.safe_dump(metadata, sort_keys=False) + "---\n\n# Amalgam\n\n"
    card += f"An edge-first biomedical metaontology for TigerGraph, built from {len(sources)} SHA-256-pinned raw sources.\n\n"
    card += "The complete final graph is licensed under PolyForm Noncommercial 1.0.0. See LICENSE.md.\n"
    card += "Cross-references are typed associations, never equivalence assertions. No synonym-driven identity merges occur.\n\n"
    card += "## Identity\n\nEvery vertex has a full deterministic UUIDv5 under the committed AMALGAM namespace. "
    card += "Integer category, predicate and taxon IDs are dictionary keys, not vertex identities. "
    card += "`vertex-ids.tsv` preserves canonical keys and `conflicts.tsv` records arbitration losses.\n\n"
    card += "## Tables\n\n"
    for table in TABLES:
        declaration = next(o for o in graph["outputs"] if o["name"] == table)
        card += f"### `{table}` ({stages[table]:,} rows)\n\n| Column | Type |\n|---|---|\n"
        for column in declaration["columns"]:
            card += f"| `{column['name']}` | `{column['type']}` |\n"
        card += "\n"
    card += '''## Loading

```python
from datasets import load_dataset
relations = load_dataset("SkyeAv/amalgam", "relations", split="subclass_of", streaming=True)
```

There are 25 relation splits, 3 attribute splits and 3 dictionary files. Physical filenames
use kebab-case; Hugging Face split identifiers use underscores. `has-category`, `in-taxon`
and `never-in-taxon` use null `OBJECT_ID` and resolve their object through `CATEGORY_ID` or
`TAXON_ID`. Other relations store full object UUIDs. There is no nodes or source parquet.

## Reproducibility

`run_manifest.json` records source hashes and counts. `graph.yaml`, `ontology.yaml`,
`transforms.yaml` and `text.yaml` pin the complete transform. The taxon dictionary uses the first 25
entries in the Tablassert-derived `taxa.yaml` allowlist in their declared order. L1/L2 follow Tablassert's
Porter2 normalization and admission order. Source code is at https://github.com/SkyeAv/Amalgam.
'''

    staging.mkdir(parents=True)
    for name in files:
        source = run / name
        target = staging / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
    (staging / "README.md").write_text(card)
    shutil.copyfile(run / "LICENSE.md", staging / "LICENSE.md")
    shutil.copyfile(run / "NOTICES.md", staging / "NOTICES.md")
    shutil.copyfile(run / "run_manifest.json", staging / "run_manifest.json")
    shutil.copyfile(run / "vertex-ids.tsv", staging / "vertex-ids.tsv")
    shutil.copyfile(run / "conflicts.tsv", staging / "conflicts.tsv")
    for name in CONFIGS:
        shutil.copyfile(root / "config" / name, staging / name)
    shutil.copyfile(model_file, staging / model_pin["path"])
    return sorted(p.relative_to(staging).as_posix() for p in staging.rglob("*") if p.is_file())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("--prepare", type=Path, required=True)
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    files = prepare(args.run, args.prepare, Path(__file__).resolve().parents[1])
    print(f"Validated and staged {len(files)} files at {args.prepare}", flush=True)
    if args.publish:
        from huggingface_hub import HfApi
        api = HfApi()
        info = api.dataset_info("SkyeAv/amalgam")
        api.upload_folder(
            repo_id="SkyeAv/amalgam", repo_type="dataset", folder_path=str(args.prepare),
            allow_patterns=files, parent_commit=info.sha,
            delete_patterns=["cliques/*.parquet", "crossrefs/*.parquet", "nodes/*.parquet",
                             "edges/*.parquet", "provenance/*.parquet", "schema/*.parquet", "sources/*.parquet",
                             "relations/*.parquet", "attributes/*.parquet", "categories/*.parquet",
                             "predicates/*.parquet", "taxa/*.parquet", "amalgam.parquet", "biolinkamalgam.parquet"],
            commit_message="Publish validated edge-first Amalgam graph",
        )
        print(api.dataset_info("SkyeAv/amalgam").sha, flush=True)


if __name__ == "__main__":
    main()
