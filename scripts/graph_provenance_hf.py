"""Shared graph vocabulary and fail-closed source, model, legal, and taxon validation."""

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
CONFIGS = (
    "sources.yaml", "graph.yaml", "model.yaml", "predicates.yaml", "ontology.yaml",
    "transforms.yaml", "text.yaml", "taxa.yaml", "biolink-model.LICENSE",
)
RUN_METADATA = ("LICENSE.md", "NOTICES.md", "run_manifest.json")


def split_name(path):
    """HF split identifiers use underscores; physical graph filenames use kebab-case."""
    name = Path(path).stem.replace("-", "_")
    if not re.fullmatch(r"[a-z][a-z0-9_]*", name):
        raise ValueError(f"invalid split name: {name}")
    return name


def card_metadata(text):
    lines = text.splitlines(keepends=True)
    if not lines or lines[0].strip() != "---":
        raise ValueError("dataset card has no YAML frontmatter")
    for index, line in enumerate(lines[1:], start=1):
        if line.strip() == "---":
            return yaml.safe_load("".join(lines[1:index])), "".join(lines[index + 1:])
    raise ValueError("dataset card has no closing frontmatter boundary")


def metadata_names(model_pin):
    return {*RUN_METADATA, *CONFIGS, model_pin["path"]}


def stage_metadata(run, root, staging):
    """Copy only provenance, legal, and configuration files; never copy baseline graph artifacts."""
    run, root, staging = Path(run), Path(root), Path(staging)
    model_pin = yaml.safe_load((root / "config/model.yaml").read_text(encoding="utf-8"))
    if (run / "LICENSE.md").read_bytes() != (root / "LICENSE").read_bytes():
        raise ValueError("LICENSE.md is not the complete unmodified PolyForm text")
    for name in RUN_METADATA:
        source = run / name
        if not source.is_file():
            raise ValueError(f"missing required file: {source}")
        shutil.copyfile(source, staging / name)
    for name in CONFIGS:
        source = root / "config" / name
        if not source.is_file():
            raise ValueError(f"missing required file: {source}")
        shutil.copyfile(source, staging / name)
    model_file = root / "config" / model_pin["path"]
    if not model_file.is_file():
        raise ValueError(f"missing required file: {model_file}")
    shutil.copyfile(model_file, staging / model_pin["path"])
    return sorted(metadata_names(model_pin))


def validate_staged_metadata(run, root, staging):
    """Byte-compare every staged metadata file with its source before any network mutation."""
    run, root, staging = Path(run), Path(root), Path(staging)
    model_pin = yaml.safe_load((root / "config/model.yaml").read_text(encoding="utf-8"))
    sources = {name: run / name for name in RUN_METADATA}
    sources.update({name: root / "config" / name for name in CONFIGS})
    sources[model_pin["path"]] = root / "config" / model_pin["path"]
    if set(sources) != metadata_names(model_pin):
        raise ValueError("internal metadata inventory mismatch")
    for name, source in sources.items():
        if (staging / name).read_bytes() != source.read_bytes():
            raise ValueError(f"staged metadata differs from source: {name}")

def validate_run(run, root):
    """Validate the local schema-6 intermediate without staging or publishing its artifacts."""
    run, root = Path(run), Path(root)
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
        raise ValueError("local edge-first intermediate schema_version 6 is required")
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
    stages = {stage["name"]: stage["rows"] for stage in manifest["stages"]}
    if set(stages) != set(TABLES) or any(count <= 0 for count in stages.values()):
        raise ValueError("incomplete graph manifest")
    if stages["categories"] != 19 or stages["predicates"] != 28 or stages["taxa"] != 25:
        raise ValueError("production dictionaries must contain 19 categories, 28 predicates and 25 taxa")
    expected_source_keys = {source["id"] + suffix for source in sources for suffix in (".sha256", ".license")}
    actual_source_keys = {key for key in manifest["extra"] if key.endswith((".sha256", ".license"))}
    if expected_source_keys != actual_source_keys:
        raise ValueError("run source inventory differs from reviewed source manifest")
    for source in sources:
        for field in ("sha256", "license"):
            if manifest["extra"].get(f"{source['id']}.{field}") != source[field]:
                raise ValueError(f"run source mismatch: {source['id']}.{field}")
    required = [
        root / "LICENSE", model_file, run / "LICENSE.md", run / "NOTICES.md",
        run / "vertex-ids.tsv", run / "conflicts.tsv",
        *(root / "config" / name for name in CONFIGS),
    ]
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
    for table in TABLES:
        declaration = next(output for output in graph["outputs"] if output["name"] == table)
        paths = sorted((run / table).glob("*.parquet"))
        if {path.name for path in paths} != expected_files[table]:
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
                pa.field(column["name"], TYPES[column["type"]], nullable=column["nullable"])
                for column in declaration["columns"]
            ])
            if not parquet.schema_arrow.equals(expected):
                raise ValueError(f"schema mismatch: {path}")
            count += parquet.metadata.num_rows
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
    return {
        "manifest": manifest,
        "sources": sources,
        "graph": graph,
        "ontology": ontology,
        "model_pin": model_pin,
        "selected_taxa": selected_taxa,
        "stages": stages,
    }
