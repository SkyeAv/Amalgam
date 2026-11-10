"""Convert, validate, and publish a lossless int32-reference Amalgam graph.

The schema-6 files remain untouched. The additive compact representation stores one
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

from publish_graph_hf import TABLES, TYPES, split_name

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


def card_metadata(text):
    lines = text.splitlines(keepends=True)
    if not lines or lines[0].strip() != "---":
        raise ValueError("base dataset card has no YAML frontmatter")
    for index, line in enumerate(lines[1:], start=1):
        if line.strip() == "---":
            return yaml.safe_load("".join(lines[1:index])), "".join(lines[index + 1:])
    raise ValueError("base dataset card has no closing frontmatter boundary")


def compact_card(base_card, manifest):
    metadata, body = card_metadata(base_card)
    configs = metadata.setdefault("configs", [])
    if any(config.get("config_name", "").startswith("compact_") for config in configs):
        raise ValueError("base card already contains a compact config")
    for family in TABLES:
        prefix = f"{family}/"
        files = sorted(
            path for path in manifest["compact"]["row_counts"] if path.startswith(prefix)
        )
        if not files:
            raise ValueError(f"compact family is empty: {family}")
        configs.append({
            "config_name": f"compact_{family}",
            "data_files": [
                {"split": split_name(Path(path)), "path": f"compact/{path}"} for path in files
            ],
        })
    for family, path in (("vertices", VERTICES), ("conflicts", CONFLICTS)):
        configs.append({
            "config_name": f"compact_{family}",
            "data_files": [{"split": family, "path": f"compact/{path}"}],
        })
    section = f"""
## Compact int32 encoding

The `compact_*` configs are an additive, lossless representation of the same corrected graph.
The schema-6 configs and files remain available.

- `compact/vertices/vertices.parquet` maps one-based int32 `ID` values to `KIND`, `KEY`, `NAME`,
  and `VERTEX_ID`. IDs are assigned in ascending `(KIND, KEY)` order and are dictionary keys,
  not stable identities.
- `VERTEX_ID` is unannotated `fixed_size_binary[16]` containing RFC 4122 big-endian UUID bytes.
  Decode with `uuid.UUID(bytes=value)`; the original 36-character UUIDv5 is reconstructed exactly.
- `SUBJECT_ID`, `OBJECT_ID`, `VERTEX_ID`, and conflict `WINNER_ID` in the other compact tables
  are int32 references to `vertices.ID`. Null references remain null. Predicate, category, and
  taxon IDs remain their original int32 dictionary keys.
- All literal values, L1/L2 keys, row ordering, predicate kinds, null masks, and Tablassert
  taxon ranks are unchanged. The original 31 tables plus typed vertex and conflict audits
  form 33 compact parquet files. Compression is Zstandard level 9.
- Baseline payload: {manifest['baseline']['total_bytes']} bytes including 31 parquet files
  and two TSV audits. Compact payload: {manifest['compact']['total_bytes']} bytes across
  33 parquet files. Savings: {manifest['savings_bytes']} bytes
  ({manifest['savings_fraction']:.2%}).

Join compact relation and attribute references to `compact_vertices.ID` when loading.
TigerGraph loaders can use the int32 dictionary IDs directly; UUID text is optional.
TigerGraph's no-NULL loading constraint still requires materializing nullable columns before load.
"""
    frontmatter = yaml.safe_dump(metadata, sort_keys=False, allow_unicode=False)
    return f"---\n{frontmatter}---\n\n{body.lstrip()}{section}"


def prepare(root, baseline, compact, base_card, staging, batch_size=100_000):
    """Validate and stage only additive compact files plus the merged dataset card."""
    root, baseline, compact, staging = Path(root), Path(baseline), Path(compact), Path(staging)
    if staging.exists():
        raise ValueError(f"compact staging already exists: {staging}")
    manifest = json.loads((compact / MANIFEST).read_text(encoding="utf-8"))
    if not manifest.get("lossless"):
        raise ValueError("compact artifact has no lossless validation verdict")
    if manifest["savings_bytes"] <= 0:
        raise ValueError("compact artifact must be smaller than the baseline payload")
    report = validate(root, baseline, compact, batch_size=batch_size)
    if report["savings_bytes"] <= 0:
        raise ValueError("validated compact artifact is not smaller")
    if report["compact"] != manifest["compact"] or report["baseline"] != manifest["baseline"]:
        raise ValueError("compact manifest differs from fresh validation")
    staging.mkdir(parents=True)
    shutil.copytree(compact, staging / "compact")
    card = compact_card(Path(base_card).read_text(encoding="utf-8"), manifest)
    (staging / "README.md").write_text(card, encoding="utf-8")
    files = sorted(path.relative_to(staging).as_posix() for path in staging.rglob("*") if path.is_file())
    if len(files) != 35:
        raise ValueError(f"unexpected compact staging inventory: {len(files)} files")
    return files


def validate_staging(staging):
    """Check the exact additive inventory and card before any network side effect."""
    staging = Path(staging)
    manifest = json.loads((staging / "compact" / MANIFEST).read_text(encoding="utf-8"))
    if not manifest.get("lossless") or manifest.get("savings_bytes", 0) <= 0:
        raise ValueError("staging manifest is not a validated smaller artifact")
    expected = {"README.md", f"compact/{MANIFEST}"}
    expected |= {f"compact/{path}" for path in manifest["compact"]["row_counts"]}
    actual = {path.relative_to(staging).as_posix() for path in staging.rglob("*") if path.is_file()}
    if actual != expected:
        raise ValueError("compact staging inventory differs from its manifest")
    metadata, _ = card_metadata((staging / "README.md").read_text(encoding="utf-8"))
    compact_paths = {
        entry["path"]
        for config in metadata["configs"]
        if config["config_name"].startswith("compact_")
        for entry in config["data_files"]
    }
    if compact_paths != expected - {"README.md", f"compact/{MANIFEST}"}:
        raise ValueError("dataset card compact data_files differ from staging")
    for relative, expected_hash in manifest["compact"]["sha256"].items():
        if file_sha256(staging / "compact" / relative) != expected_hash:
            raise ValueError(f"staged parquet SHA-256 mismatch: {relative}")
    return sorted(actual)


def publish(staging, repo_id="SkyeAv/amalgam"):
    """Add compact files in one parent-pinned commit; never delete schema-6 files."""
    from huggingface_hub import CommitOperationAdd, HfApi

    staging = Path(staging)
    validate_staging(staging)
    files = sorted(path for path in staging.rglob("*") if path.is_file())
    api = HfApi()
    info = api.dataset_info(repo_id)
    operations = [
        CommitOperationAdd(
            path_in_repo=path.relative_to(staging).as_posix(),
            path_or_fileobj=str(path),
        )
        for path in files
    ]
    api.create_commit(
        repo_id=repo_id,
        repo_type="dataset",
        operations=operations,
        commit_message="Add lossless compact int32 graph encoding",
        parent_commit=info.sha,
    )
    revision = api.dataset_info(repo_id).sha
    for name in ("README.md", "compact/manifest.json", "compact/taxa/taxa.parquet"):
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
    print(revision)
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
    prepare_parser.add_argument("--base-card", type=Path, required=True)
    prepare_parser.add_argument("--staging", type=Path, required=True)
    prepare_parser.add_argument("--batch-size", type=int, default=100_000)
    publish_parser = subcommands.add_parser("publish")
    publish_parser.add_argument("--staging", type=Path, required=True)
    publish_parser.add_argument("--repo-id", default="SkyeAv/amalgam")
    args = parser.parse_args(argv)
    if args.command == "convert":
        print(json.dumps(convert(args.root, args.baseline, args.compact, args.batch_size), indent=2))
    elif args.command == "validate":
        print(json.dumps(validate(args.root, args.baseline, args.compact, args.batch_size), indent=2))
    elif args.command == "prepare":
        files = prepare(args.root, args.baseline, args.compact, args.base_card, args.staging, args.batch_size)
        print(f"Validated and staged {len(files)} additive compact files at {args.staging}")
    else:
        publish(args.staging, args.repo_id)


if __name__ == "__main__":
    main()
