"""Convert, validate, and publish Amalgam's canonical int32-reference graph.

The local schema-6 intermediate is never published. The canonical representation stores one
binary16 UUID dictionary and replaces repeated UUID references with int32 dictionary IDs.
Full conversion builds global in-memory indexes and runs on wenceslaus, not the laptop.
"""

import argparse
import csv
import hashlib
import itertools
import json
import shutil
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from graph_provenance_hf import (
    TABLES, TYPES, card_metadata, metadata_names, split_name, stage_metadata,
    validate_run, validate_staged_metadata,
)

VERTICES = "vertices/vertices.parquet"
CONFLICTS = "conflicts/conflicts.parquet"
MANIFEST = "manifest.json"
REFERENCE_COLUMNS = {"SUBJECT_ID", "OBJECT_ID", "VERTEX_ID", "WINNER_ID"}
VERTEX_FIELDS = ["VERTEX_ID", "KIND", "KEY", "NAME"]
CONFLICT_FIELDS = ["LEVEL", "CATEGORY", "TAXON", "VALUE", "NAME_KEY", "LOSER_KEY", "WINNER_ID"]
ENCODING = "global-int32-uuid-binary16-zstd9"
UUID_ENCODING = "rfc4122-big-endian-binary16"


def expected_inventory(root):
    """Read the reviewed table inventory and baseline Arrow schemas from YAML."""
    root = Path(root)
    graph = yaml.safe_load((root / "config/graph.yaml").read_text(encoding="utf-8"))
    ontology = yaml.safe_load((root / "config/ontology.yaml").read_text(encoding="utf-8"))
    schemas = {}
    for declaration in graph["outputs"]:
        family = declaration["name"]
        schema = pa.schema([
            pa.field(column["name"], TYPES[column["type"]], nullable=column["nullable"])
            for column in declaration["columns"]
        ])
        if family in ("categories", "predicates", "taxa"):
            schemas[f"{family}/{family}.parquet"] = schema
            continue
        kind = "relation" if family == "relations" else "attribute"
        for predicate in ontology["predicates"]:
            if predicate["kind"] == kind:
                schemas[f"{family}/{predicate['name']}.parquet"] = schema
    if len(schemas) != 31:
        raise ValueError(f"expected 31 declared graph tables, got {len(schemas)}")
    return schemas


def vertex_schema():
    return pa.schema(
        [
            pa.field("ID", pa.int32(), nullable=False),
            pa.field(
                "VERTEX_ID",
                pa.binary(16),
                nullable=False,
                metadata={b"amalgam.encoding": UUID_ENCODING.encode("ascii")},
            ),
            pa.field("KIND", pa.string(), nullable=False),
            pa.field("KEY", pa.string(), nullable=False),
            pa.field("NAME", pa.string(), nullable=False),
        ],
        metadata={b"amalgam.id.policy": b"one-based row number in ascending KIND,KEY order"},
    )


def compact_schema(baseline):
    fields = []
    for field in baseline:
        if field.name not in REFERENCE_COLUMNS:
            fields.append(field)
            continue
        metadata = dict(field.metadata or {})
        metadata[b"amalgam.reference"] = b"vertices.ID"
        fields.append(pa.field(field.name, pa.int32(), nullable=field.nullable, metadata=metadata))
    return pa.schema(fields)


def writer_options(schema):
    strings = [field.name for field in schema if pa.types.is_string(field.type)]
    return {
        "compression": "zstd",
        "compression_level": 9,
        "use_dictionary": strings if strings else False,
        "write_statistics": True,
    }


def file_sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def payload_sizes(baseline):
    baseline = Path(baseline)
    files = list(baseline.rglob("*.parquet"))
    parquet = sum(path.stat().st_size for path in files)
    vertex = (baseline / "vertex-ids.tsv").stat().st_size
    conflicts = (baseline / "conflicts.tsv").stat().st_size
    return {
        "parquet_files": len(files),
        "parquet_bytes": parquet,
        "vertex_tsv_bytes": vertex,
        "conflicts_tsv_bytes": conflicts,
        "total_bytes": parquet + vertex + conflicts,
    }


def compact_sizes(compact):
    files = sorted(path for path in Path(compact).rglob("*.parquet"))
    parquet = sum(path.stat().st_size for path in files)
    return files, {
        "parquet_files": len(files),
        "parquet_bytes": parquet,
        "total_bytes": parquet,
        "row_counts": {
            path.relative_to(compact).as_posix(): pq.ParquetFile(path).metadata.num_rows for path in files
        },
        "sha256": {path.relative_to(compact).as_posix(): file_sha256(path) for path in files},
    }


def spark_tsv_lines(stream):
    """Protect literal unquoted backslashes before Python parses Spark's quoted-field escapes."""
    in_quotes = False
    field_start = True
    escaped = False
    for line in stream:
        if not escaped and "\\" not in line and '"' not in line:
            yield line
            continue
        output = []
        for char in line:
            if in_quotes:
                output.append(char)
                if escaped:
                    escaped = False
                elif char == "\\":
                    escaped = True
                elif char == '"':
                    in_quotes = False
                    field_start = False
            elif char == "\\":
                output.append("\\\\")
                field_start = False
            elif char == '"' and field_start:
                output.append(char)
                in_quotes = True
            else:
                output.append(char)
                field_start = char in "\t\r\n"
        yield "".join(output)

def tsv_batches(path, fields, batch_size):
    """Stream Spark TSV losslessly, including unquoted backslashes and quoted special characters."""
    with Path(path).open("r", encoding="utf-8", newline="") as stream:
        reader = csv.reader(
            spark_tsv_lines(stream),
            delimiter="\t",
            quotechar='"',
            doublequote=False,
            escapechar="\\",
            strict=True,
        )
        try:
            header = next(reader)
        except StopIteration as error:
            raise ValueError(f"TSV is empty: {path}") from error
        except csv.Error as error:
            raise ValueError(f"Malformed Spark TSV: {path}: {error}") from error
        if header != fields:
            raise ValueError(f"TSV header mismatch: {path}")
        batch = []
        try:
            for row in reader:
                if len(row) != len(fields):
                    raise ValueError(f"TSV field count mismatch: {path}: {len(row)}")
                batch.append(row)
                if len(batch) == batch_size:
                    yield {field: [row[index] for row in batch] for index, field in enumerate(fields)}
                    batch = []
        except csv.Error as error:
            raise ValueError(f"Malformed Spark TSV: {path}: {error}") from error
        if batch:
            yield {field: [row[index] for row in batch] for index, field in enumerate(fields)}


def canonical_uuid(value):
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError) as error:
        raise ValueError(f"invalid canonical UUID: {value!r}") from error
    if str(parsed) != value:
        raise ValueError(f"invalid canonical UUID: {value!r}")
    return parsed


def reference_id(value, references, column):
    if value is None:
        return None
    key = canonical_uuid(value).bytes
    try:
        return references[key]
    except KeyError as error:
        raise ValueError(f"unknown vertex UUID in {column}: {value}") from error


def convert(root, baseline, compact, batch_size=100_000):
    """Convert a complete schema-6 run and then prove full lossless equivalence."""
    root, baseline, compact = Path(root), Path(baseline), Path(compact)
    if compact.exists():
        raise ValueError(f"compact output already exists: {compact}")
    expected = expected_inventory(root)
    actual = {
        path.relative_to(baseline).as_posix(): path
        for path in baseline.rglob("*.parquet")
    }
    if set(actual) != set(expected):
        missing = sorted(set(expected) - set(actual))
        extra = sorted(set(actual) - set(expected))
        raise ValueError(f"baseline inventory mismatch: missing={missing}, extra={extra}")
    if not (baseline / "vertex-ids.tsv").is_file() or not (baseline / "conflicts.tsv").is_file():
        raise ValueError("baseline vertex and conflict TSV audits are required")
    compact.mkdir(parents=True)

    references = {}
    vertex_path = compact / VERTICES
    vertex_path.parent.mkdir(parents=True)
    count = 0
    previous = None
    with pq.ParquetWriter(vertex_path, vertex_schema(), **writer_options(vertex_schema())) as writer:
        for batch in tsv_batches(baseline / "vertex-ids.tsv", VERTEX_FIELDS, batch_size):
            ids = []
            binary = []
            for raw_uuid, kind, key in zip(batch["VERTEX_ID"], batch["KIND"], batch["KEY"]):
                order = (kind, key)
                if previous is not None and order <= previous:
                    raise ValueError(f"vertex rows are not strictly ordered by KIND,KEY: {order}")
                previous = order
                parsed = canonical_uuid(raw_uuid)
                if parsed.bytes in references:
                    raise ValueError(f"duplicate vertex UUID: {raw_uuid}")
                count += 1
                if count > 2_147_483_647:
                    raise ValueError("vertex dictionary exceeds int32 capacity")
                references[parsed.bytes] = count
                ids.append(count)
                binary.append(parsed.bytes)
            table = pa.table(
                {
                    "ID": pa.array(ids, type=pa.int32()),
                    "VERTEX_ID": pa.array(binary, type=pa.binary(16)),
                    "KIND": batch["KIND"],
                    "KEY": batch["KEY"],
                    "NAME": batch["NAME"],
                },
                schema=vertex_schema(),
            )
            writer.write_table(table)

    for relative, baseline_schema in expected.items():
        source = actual[relative]
        destination = compact / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        schema = compact_schema(baseline_schema)
        with pq.ParquetWriter(destination, schema, **writer_options(schema)) as writer:
            for batch in pq.ParquetFile(source).iter_batches(batch_size=batch_size):
                arrays = []
                for index, field in enumerate(batch.schema):
                    column = batch.column(index).to_pylist()
                    if field.name in REFERENCE_COLUMNS:
                        arrays.append(pa.array(
                            [reference_id(value, references, field.name) for value in column], type=pa.int32()
                        ))
                    else:
                        arrays.append(batch.column(index))
                writer.write_table(pa.Table.from_arrays(arrays, schema=schema))

    conflict_path = compact / CONFLICTS
    conflict_path.parent.mkdir(parents=True)
    conflict_schema = pa.schema([
        pa.field(name, pa.int32() if name == "WINNER_ID" else pa.string(), nullable=True)
        for name in CONFLICT_FIELDS
    ])
    with pq.ParquetWriter(conflict_path, conflict_schema, **writer_options(conflict_schema)) as writer:
        for batch in tsv_batches(baseline / "conflicts.tsv", CONFLICT_FIELDS, batch_size):
            writer.write_table(pa.table(
                {
                    **{name: batch[name] for name in CONFLICT_FIELDS[:-1]},
                    "WINNER_ID": pa.array(
                        [reference_id(value, references, "WINNER_ID") for value in batch["WINNER_ID"]],
                        type=pa.int32(),
                    ),
                },
                schema=conflict_schema,
            ))

    del references
    baseline_sizes = payload_sizes(baseline)
    files, compact_summary = compact_sizes(compact)
    if len(files) != 33:
        raise ValueError(f"compact inventory mismatch: {len(files)} parquet files")
    source_manifest = baseline / "run_manifest.json"
    source = json.loads(source_manifest.read_text(encoding="utf-8"))
    manifest = {
        "schema_version": 1,
        "encoding": ENCODING,
        "uuid_namespace": source["extra"]["uuid_namespace"],
        "uuid_encoding": UUID_ENCODING,
        "vertex_id_policy": "one-based row number in ascending KIND,KEY order; dictionary key only",
        "compression": {"codec": "zstd", "level": 9},
        "taxa_selection": source["extra"]["taxa_selection"],
        "source_run_manifest_sha256": hashlib.sha256(source_manifest.read_bytes()).hexdigest(),
        "baseline": baseline_sizes,
        "compact": compact_summary,
        "savings_bytes": baseline_sizes["total_bytes"] - compact_summary["total_bytes"],
        "savings_fraction": 1 - compact_summary["total_bytes"] / baseline_sizes["total_bytes"],
        "lossless": False,
    }
    (compact / MANIFEST).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    report = validate(root, baseline, compact, batch_size=batch_size)
    manifest["lossless"] = True
    (compact / MANIFEST).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return report


def decoded_reference(value, id_to_uuid, column):
    if value is None:
        return None
    if type(value) is not int or value <= 0 or value >= len(id_to_uuid):
        raise ValueError(f"unknown vertex ID in {column}: {value}")
    return id_to_uuid[value]


def compare_batches(left, right, references, relative, id_to_uuid, id_to_name):
    if left is None or right is None or left.num_rows != right.num_rows:
        raise ValueError(f"row count mismatch: {relative}")
    for index, field in enumerate(left.schema):
        before = left.column(index).to_pylist()
        after = right.column(index).to_pylist()
        if field.name in references:
            after = [decoded_reference(value, id_to_uuid, field.name) for value in after]
        if before != after:
            raise ValueError(f"value mismatch: {relative}: {field.name}")
    # Dictionary display names are independent baseline literals, not required to equal vertex audit names.
    # This separate has-name check also detects baseline-internal TSV/parquet disagreement before publication.
    name_reference = ("SUBJECT_ID", "VALUE") if relative == "attributes/has-name.parquet" else None
    if name_reference:
        ids = right[name_reference[0]].to_pylist()
        names = right[name_reference[1]].to_pylist()
        for vertex_id, name in zip(ids, names):
            if type(vertex_id) is not int or vertex_id <= 0 or vertex_id >= len(id_to_name):
                raise ValueError(f"unknown vertex ID in {relative}: {vertex_id}")
            if id_to_name[vertex_id] != name:
                raise ValueError(f"vertex name mismatch: {relative}: {vertex_id}")


def validate(root, baseline, compact, batch_size=100_000):
    """Independently read every baseline and compact row and compare all values."""
    root, baseline, compact = Path(root), Path(baseline), Path(compact)
    expected = expected_inventory(root)
    files = sorted(path for path in compact.rglob("*.parquet"))
    actual = {path.relative_to(compact).as_posix(): path for path in files}
    required = set(expected) | {VERTICES, CONFLICTS}
    if set(actual) != required:
        raise ValueError("compact inventory mismatch")

    if pq.read_schema(compact / VERTICES) != vertex_schema():
        raise ValueError("schema mismatch: vertices/vertices.parquet")
    id_to_uuid = [None]
    id_to_name = [None]
    seen = set()
    previous = None
    arrow_vertices = pq.ParquetFile(compact / VERTICES).iter_batches(batch_size=batch_size)
    tsv_vertices = tsv_batches(baseline / "vertex-ids.tsv", VERTEX_FIELDS, batch_size)
    count = 0
    for text, arrow in itertools.zip_longest(tsv_vertices, arrow_vertices):
        if text is None or arrow is None or len(text["KEY"]) != arrow.num_rows:
            raise ValueError("row count mismatch: vertices/vertices.parquet")
        for index in range(arrow.num_rows):
            count += 1
            raw_uuid = text["VERTEX_ID"][index]
            parsed = canonical_uuid(raw_uuid)
            if arrow["ID"][index].as_py() != count:
                raise ValueError("vertex ID sequence mismatch")
            binary = arrow["VERTEX_ID"][index].as_py()
            if str(uuid.UUID(bytes=binary)) != raw_uuid:
                raise ValueError("UUID round-trip mismatch in vertices")
            kind, key, name = text["KIND"][index], text["KEY"][index], text["NAME"][index]
            order = (kind, key)
            if previous is not None and order <= previous:
                raise ValueError("vertex rows are not strictly ordered by KIND,KEY")
            previous = order
            if parsed.bytes in seen:
                raise ValueError(f"duplicate vertex UUID: {raw_uuid}")
            seen.add(parsed.bytes)
            if arrow["KIND"][index].as_py() != kind or arrow["KEY"][index].as_py() != key:
                raise ValueError("vertex key mismatch")
            if arrow["NAME"][index].as_py() != name:
                raise ValueError("vertex name mismatch")
            id_to_uuid.append(raw_uuid)
            id_to_name.append(name)

    for relative, baseline_schema in expected.items():
        compact_file = pq.ParquetFile(compact / relative)
        if compact_file.schema_arrow != compact_schema(baseline_schema):
            raise ValueError(f"schema mismatch: {relative}")
        baseline_file = pq.ParquetFile(baseline / relative)
        for left, right in itertools.zip_longest(
            baseline_file.iter_batches(batch_size=batch_size),
            compact_file.iter_batches(batch_size=batch_size),
        ):
            compare_batches(left, right, REFERENCE_COLUMNS, relative, id_to_uuid, id_to_name)

    conflict_schema = pa.schema([
        pa.field(name, pa.int32() if name == "WINNER_ID" else pa.string(), nullable=True)
        for name in CONFLICT_FIELDS
    ])
    if pq.read_schema(compact / CONFLICTS) != conflict_schema:
        raise ValueError("schema mismatch: conflicts/conflicts.parquet")
    arrow_conflicts = pq.ParquetFile(compact / CONFLICTS).iter_batches(batch_size=batch_size)
    for text, arrow in itertools.zip_longest(
        tsv_batches(baseline / "conflicts.tsv", CONFLICT_FIELDS, batch_size), arrow_conflicts
    ):
        if text is None or arrow is None or len(text["WINNER_ID"]) != arrow.num_rows:
            raise ValueError("row count mismatch: conflicts/conflicts.parquet")
        for field in CONFLICT_FIELDS[:-1]:
            if text[field] != arrow[field].to_pylist():
                raise ValueError(f"value mismatch: conflicts/conflicts.parquet: {field}")
        expected_winners = text["WINNER_ID"]
        actual_winners = [
            decoded_reference(value, id_to_uuid, "WINNER_ID") for value in arrow["WINNER_ID"].to_pylist()
        ]
        if expected_winners != actual_winners:
            raise ValueError("value mismatch: conflicts/conflicts.parquet: WINNER_ID")

    baseline_summary = payload_sizes(baseline)
    _, compact_summary = compact_sizes(compact)
    manifest_path = compact / MANIFEST
    if manifest_path.is_file():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if manifest["baseline"] != baseline_summary or manifest["compact"] != compact_summary:
            raise ValueError("manifest payload sizes or row counts differ from the artifact")
    return {
        "lossless": True,
        "baseline": baseline_summary,
        "compact": compact_summary,
        "savings_bytes": baseline_summary["total_bytes"] - compact_summary["total_bytes"],
        "savings_fraction": 1 - compact_summary["total_bytes"] / baseline_summary["total_bytes"],
    }



def canonical_card(manifest):
    configs = []
    for family in TABLES:
        prefix = f"{family}/"
        files = sorted(path for path in manifest["compact"]["row_counts"] if path.startswith(prefix))
        if not files:
            raise ValueError(f"canonical family is empty: {family}")
        configs.append({
            "config_name": family,
            **({"default": True} if family == "relations" else {}),
            "data_files": [{"split": split_name(Path(path)), "path": path} for path in files],
        })
    for family, path in (("vertices", VERTICES), ("conflicts", CONFLICTS)):
        configs.append({
            "config_name": family,
            "data_files": [{"split": family, "path": path}],
        })
    metadata = {
        "pretty_name": "Amalgam",
        "license": "other",
        "license_name": "polyform-noncommercial-1.0.0",
        "license_link": "LICENSE.md",
        "configs": configs,
        "tags": ["biology", "biomedical", "knowledge-graph", "tigergraph"],
    }
    body = f"""# Amalgam

An edge-first biomedical metaontology for TigerGraph, built from SHA-256-pinned raw sources.
The complete final graph is licensed under PolyForm Noncommercial 1.0.0. See LICENSE.md.
Upstream notices are preserved in NOTICES.md. Cross-references are typed associations, never
equivalence assertions.

## Canonical int32 encoding

The seven configs are the complete graph. No legacy string-UUID or TSV artifacts are published.

- `vertices/vertices.parquet` maps one-based int32 `ID` values to `KIND`, `KEY`, `NAME`, and
  `VERTEX_ID`. IDs follow ascending `(KIND, KEY)` order and are dictionary keys, not identities.
- Vertex `VERTEX_ID` is unannotated `fixed_size_binary[16]` containing RFC 4122 big-endian UUID
  bytes. Decode with `uuid.UUID(bytes=value)` to reconstruct the exact UUIDv5 text.
- `SUBJECT_ID`, `OBJECT_ID`, `VERTEX_ID`, and conflict `WINNER_ID` in other tables are int32
  references to `vertices.ID`. Null references remain null. Predicate, category, and taxon IDs
  remain their original int32 dictionary keys.
- All literal values, L1/L2 keys, row ordering, predicate kinds, null masks, and Tablassert taxon
  ranks are preserved. The 33 parquet files use Zstandard level 9.
- Validated payload: {manifest['compact']['total_bytes']} bytes. The local intermediate comparison
  baseline was {manifest['baseline']['total_bytes']} bytes including two TSV audits; savings are
  {manifest['savings_bytes']} bytes ({manifest['savings_fraction']:.2%}).

Join relation and attribute references to `vertices.ID` when loading. TigerGraph loaders can use
the int32 dictionary IDs directly; UUID text is optional. TigerGraph's no-NULL loading constraint
still requires materializing nullable columns before load.

## Loading

```python
from datasets import load_dataset
relations = load_dataset("SkyeAv/amalgam", "relations", split="subclass_of", streaming=True)
vertices = load_dataset("SkyeAv/amalgam", "vertices", split="vertices", streaming=True)
```

Physical filenames use kebab-case; HF split identifiers use underscores. `has-category`, `in-taxon`,
and `never-in-taxon` use null `OBJECT_ID` and resolve their object through `CATEGORY_ID` or `TAXON_ID`.
"""
    frontmatter = yaml.safe_dump(metadata, sort_keys=False, allow_unicode=False)
    return f"---\n{frontmatter}---\n\n{body}"


def prepare(root, baseline, compact, staging, batch_size=100_000):
    """Validate and stage only the canonical graph plus legal and provenance metadata."""
    root, baseline, compact, staging = Path(root), Path(baseline), Path(compact), Path(staging)
    if staging.exists():
        raise ValueError(f"canonical staging already exists: {staging}")
    manifest = json.loads((compact / MANIFEST).read_text(encoding="utf-8"))
    if not manifest.get("lossless"):
        raise ValueError("canonical artifact has no lossless validation verdict")
    if manifest["savings_bytes"] <= 0:
        raise ValueError("canonical artifact must be smaller than the baseline payload")
    report = validate(root, baseline, compact, batch_size=batch_size)
    if report["savings_bytes"] <= 0:
        raise ValueError("validated canonical artifact is not smaller")
    if report["compact"] != manifest["compact"] or report["baseline"] != manifest["baseline"]:
        raise ValueError("canonical manifest differs from fresh validation")
    staging.mkdir(parents=True)
    shutil.copytree(compact, staging, dirs_exist_ok=True)
    stage_metadata(baseline, root, staging)
    (staging / "README.md").write_text(canonical_card(manifest), encoding="utf-8")
    files = sorted(path.relative_to(staging).as_posix() for path in staging.rglob("*") if path.is_file())
    if len(files) != 48:
        raise ValueError(f"unexpected canonical staging inventory: {len(files)} files")
    return files


def validate_staging(staging):
    """Check the exact canonical inventory, configs, and content hashes before network side effects."""
    staging = Path(staging)
    manifest = json.loads((staging / MANIFEST).read_text(encoding="utf-8"))
    if not manifest.get("lossless") or manifest.get("savings_bytes", 0) <= 0:
        raise ValueError("staging manifest is not a validated smaller artifact")
    model_pin = yaml.safe_load((staging / "model.yaml").read_text(encoding="utf-8"))
    expected = {"README.md", MANIFEST, *metadata_names(model_pin)}
    expected |= set(manifest["compact"]["row_counts"])
    actual = {path.relative_to(staging).as_posix() for path in staging.rglob("*") if path.is_file()}
    if actual != expected:
        raise ValueError("canonical staging inventory differs from its manifest")
    metadata, _ = card_metadata((staging / "README.md").read_text(encoding="utf-8"))
    configs = metadata["configs"]
    if [config["config_name"] for config in configs] != [*TABLES, "vertices", "conflicts"]:
        raise ValueError("dataset card must declare exactly the seven canonical configs")
    if any(config["config_name"].startswith("compact_") for config in configs):
        raise ValueError("compact_ config prefixes are forbidden")
    data_paths = {entry["path"] for config in configs for entry in config["data_files"]}
    if data_paths != set(manifest["compact"]["row_counts"]):
        raise ValueError("dataset card data_files differ from staging")
    for relative, expected_hash in manifest["compact"]["sha256"].items():
        if file_sha256(staging / relative) != expected_hash:
            raise ValueError(f"staged parquet SHA-256 mismatch: {relative}")
    return sorted(actual)


def noncanonical_artifacts(paths, canonical_files):
    """List data paths forbidden after canonical publication; metadata is never included."""
    canonical = set(canonical_files)
    return sorted(
        path for path in set(paths)
        if path.startswith("compact/")
        or (path.endswith(".parquet") and path not in canonical)
        or (path.endswith(".tsv") and path not in canonical)
    )

def publication_plan(staged_files, current_files):
    """Return canonical additions and explicit deletion of every noncanonical data artifact."""
    return sorted(set(staged_files)), noncanonical_artifacts(current_files, staged_files)

def publish(root, baseline, staging, repo_id="SkyeAv/amalgam", expected_parent=None):
    """Make compact parquet canonical in one parent-pinned commit with explicit legacy deletions."""
    from huggingface_hub import CommitOperationAdd, CommitOperationDelete, HfApi, RepoFile

    root, baseline, staging = Path(root), Path(baseline), Path(staging)
    staged = validate_staging(staging)
    validate_staged_metadata(baseline, root, staging)
    provenance = validate_run(baseline, root)
    manifest = json.loads((staging / MANIFEST).read_text(encoding="utf-8"))
    source_hash = hashlib.sha256((baseline / "run_manifest.json").read_bytes()).hexdigest()
    if manifest["source_run_manifest_sha256"] != source_hash:
        raise ValueError("canonical manifest differs from the validated source run")
    for family in TABLES:
        rows = sum(
            count for path, count in manifest["compact"]["row_counts"].items()
            if path.startswith(f"{family}/")
        )
        if rows != provenance["stages"][family]:
            raise ValueError(f"canonical row count differs from source run: {family}")

    api = HfApi()
    info = api.dataset_info(repo_id)
    if expected_parent is None or info.sha != expected_parent:
        raise ValueError(f"HF parent mismatch: expected {expected_parent}, found {info.sha}")
    current_files = {
        item.path for item in api.list_repo_tree(repo_id, repo_type="dataset", revision=info.sha, recursive=True)
        if isinstance(item, RepoFile)
    }
    additions, deletions = publication_plan(staged, current_files)
    operations = [
        CommitOperationAdd(path_in_repo=path, path_or_fileobj=str(staging / path))
        for path in additions
    ] + [CommitOperationDelete(path_in_repo=path) for path in deletions]
    commit = api.create_commit(
        repo_id=repo_id,
        repo_type="dataset",
        operations=operations,
        commit_message="Make compact int32 graph canonical",
        parent_commit=info.sha,
    )
    revision = commit.oid
    print(f"HF_REVISION={revision}", flush=True)
    for name in ("README.md", MANIFEST, "taxa/taxa.parquet"):
        expected = (staging / name).read_bytes()
        url = f"https://huggingface.co/datasets/{repo_id}/resolve/{revision}/{name}"
        for attempt in range(12):
            try:
                with urllib.request.urlopen(url, timeout=120) as response:
                    actual = response.read()
                if actual != expected:
                    raise ValueError(f"uploaded bytes differ in commit {revision}: {name}")
                break
            except urllib.error.HTTPError as error:
                if error.code != 404 or attempt == 11:
                    raise
                time.sleep(10)
    after_files = {
        item.path for item in api.list_repo_tree(repo_id, repo_type="dataset", revision=revision, recursive=True)
        if isinstance(item, RepoFile)
    }
    if not set(additions).issubset(after_files) or set(deletions) & after_files:
        raise ValueError(f"canonical HF inventory mismatch in commit {revision}")
    leftovers = noncanonical_artifacts(after_files, additions)
    if leftovers:
        raise ValueError(f"noncanonical data artifacts remain in commit {revision}: {leftovers}")
    return revision


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    subcommands = parser.add_subparsers(dest="command", required=True)
    for name in ("convert", "validate"):
        command = subcommands.add_parser(name)
        command.add_argument("--root", type=Path, default=Path.cwd())
        command.add_argument("--baseline", type=Path, required=True)
        command.add_argument("--compact", type=Path, required=True)
        command.add_argument("--batch-size", type=int, default=100_000)
    prepare_parser = subcommands.add_parser("prepare")
    prepare_parser.add_argument("--root", type=Path, default=Path.cwd())
    prepare_parser.add_argument("--baseline", type=Path, required=True)
    prepare_parser.add_argument("--compact", type=Path, required=True)
    prepare_parser.add_argument("--staging", type=Path, required=True)
    prepare_parser.add_argument("--batch-size", type=int, default=100_000)
    publish_parser = subcommands.add_parser("publish")
    publish_parser.add_argument("--root", type=Path, default=Path.cwd())
    publish_parser.add_argument("--baseline", type=Path, required=True)
    publish_parser.add_argument("--staging", type=Path, required=True)
    publish_parser.add_argument("--repo-id", default="SkyeAv/amalgam")
    publish_parser.add_argument("--expected-parent", required=True)
    args = parser.parse_args(argv)
    if args.command == "convert":
        print(json.dumps(convert(args.root, args.baseline, args.compact, args.batch_size), indent=2))
    elif args.command == "validate":
        print(json.dumps(validate(args.root, args.baseline, args.compact, args.batch_size), indent=2))
    elif args.command == "prepare":
        files = prepare(args.root, args.baseline, args.compact, args.staging, args.batch_size)
        print(f"Validated and staged {len(files)} canonical files at {args.staging}")
    else:
        publish(args.root, args.baseline, args.staging, args.repo_id, args.expected_parent)


if __name__ == "__main__":
    main()
