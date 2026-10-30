"""Publish a validated manifest-only graph, never legacy BABEL exports.

Usage: uv run --with huggingface_hub --with pyarrow --with pyyaml python
scripts/publish_graph_hf.py RUN --prepare STAGING [--publish]
"""

import argparse
import json
import re
import shutil
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

TABLES = ("nodes", "edges", "provenance", "schema")
TYPES = {"string": pa.string(), "string_array": pa.list_(pa.string()), "boolean": pa.bool_()}


def split_name(path):
    """Public filenames omit the redundant Biolink namespace; values keep their CURIEs."""
    name = re.sub(r"^biolink_", "", Path(path).stem)
    if not re.fullmatch(r"[a-z][a-z0-9_]*", name):
        raise ValueError(f"invalid split name: {name}")
    return name


def prepare(run, staging, root):
    """Check pinned run identity, inventories, types and footer counts before staging."""
    run, staging, root = map(Path, (run, staging, root))
    if staging.exists():
        raise ValueError("staging must be a fresh directory")
    manifest = json.loads((run / "run_manifest.json").read_text())
    sources = yaml.safe_load((root / "config/sources.yaml").read_text())["sources"]
    graph = yaml.safe_load((root / "config/graph.yaml").read_text())
    stages = {s["name"]: s["rows"] for s in manifest["stages"]}
    if set(stages) != set(TABLES) or any(n <= 0 for n in stages.values()):
        raise ValueError("incomplete graph manifest")
    expected_source_keys = {s["id"] + suffix for s in sources for suffix in (".sha256", ".license")}
    actual_source_keys = {k for k in manifest["extra"] if k.endswith((".sha256", ".license"))}
    if expected_source_keys != actual_source_keys:
        raise ValueError("run source inventory differs from reviewed source manifest")
    for source in sources:
        for field in ("sha256", "license"):
            if manifest["extra"].get(f"{source['id']}.{field}") != source[field]:
                raise ValueError(f"run source mismatch: {source['id']}.{field}")
    for path in [root / "LICENSE", *(root / "config" / n for n in
                 ("sources.yaml", "graph.yaml", "predicates.yaml", "biolink-model.LICENSE"))]:
        if not path.is_file():
            raise ValueError(f"missing notice or config: {path}")
    files = []
    configs = []
    for table in TABLES:
        declaration = next(o for o in graph["outputs"] if o["name"] == table)
        paths = sorted((run / table).glob("*.parquet"))
        if not paths:
            raise ValueError(f"empty table: {table}")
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
            expected = pa.schema([(c["name"], TYPES[c["type"]]) for c in declaration["columns"]])
            # Spark writes non-nullable fields; compare names/types, not Arrow field nullability.
            actual = pa.schema([
                (f.name, pa.list_(f.type.value_type) if pa.types.is_list(f.type) else f.type)
                for f in parquet.schema_arrow
            ])
            if not actual.equals(expected):
                raise ValueError(f"schema mismatch: {path}")
            count += parquet.metadata.num_rows
            files.append(f"{table}/{split}.parquet")
        if count != stages[table]:
            raise ValueError(f"row count mismatch: {table}: {count} != {stages[table]}")
        configs.append({"config_name": table, **({"default": True} if table == "nodes" else {}),
                        "data_files": [{"split": split, "path": f"{table}/{split}.parquet"} for split in splits]})
    metadata = {"pretty_name": "Amalgam", "license": "other",
                "license_name": "polyform-noncommercial-1.0.0", "license_link": "LICENSE.md",
                "configs": configs, "tags": ["biology", "biomedical", "knowledge-graph", "biolink"]}
    card = "---\n" + yaml.safe_dump(metadata, sort_keys=False) + "---\n\n# Amalgam\n\n"
    card += f"A biomedical graph built from {len(sources)} SHA-256-pinned, reviewed raw sources. No mixed BABEL exports.\n\n"
    card += "Typed cross-references are not equivalence assertions. No synonym-driven identity merges.\n"
    card += "Nodes include referenced identifiers as stubs; null names mean no label was supplied.\n\n"
    card += "## Tables\n\n"
    for table in TABLES:
        declaration = next(o for o in graph["outputs"] if o["name"] == table)
        card += f"### `{table}` ({stages[table]:,} rows)\n\n"
        card += "| Column | Type |\n|---|---|\n"
        for c in declaration["columns"]:
            card += f"| `{c['name']}` | `{c['type']}` |\n"
        card += "\n"
    card += '''## Loading

```python
from datasets import load_dataset
nodes = load_dataset("SkyeAv/amalgam", "nodes", split="gene", streaming=True)
```

This release replaces the legacy `cliques`/`crossrefs` layout. Use `nodes`, `edges`,
`provenance` and `schema`; split names reflect categories, predicates, sources and model kinds.
`DIRECT` marks direct assertions (this release exports source assertions). `RELATION` preserves
source relation tokens. Provenance records source-record contributions, not per-name attribution.
The model schema includes Biolink hierarchy and registered external predicates.

## License

PolyForm Noncommercial 1.0.0 covers Amalgam code and original compilation rights
(selection and arrangement, to the extent protectable). Upstream content retains its
own licenses and attribution requirements. Independently available upstream rights
and public-domain status are unchanged. See [LICENSE.md](LICENSE.md).
Prior Apache-2.0 grants remain valid. This is not a blanket noncommercial relicensing
of third-party data.

## Reproducibility

`run_manifest.json` records source hashes, licenses and counts. `sources.yaml` records
raw URLs, attribution and review dates; `graph.yaml` is the explicit table contract.
`predicates.yaml` records the relation policy. Full source and pipeline are at
https://github.com/SkyeAv/Amalgam. Raw upstream files are not redistributed here.
'''
    notice = """# Amalgam graph data terms

Amalgam code and original compilation rights (selection and arrangement, to the extent
protectable) are licensed under [PolyForm Noncommercial 1.0.0](POLYFORM-NONCOMMERCIAL-1.0.0.md).
For that grant, the licensed work includes Amalgam's original compilation contributions.
Upstream content is not relicensed. Independently available upstream rights and
public-domain status remain unchanged; retain all attribution and source notices.
This grant does not authorize uses withheld by upstream licensors.
Previously distributed Apache-2.0 versions retain their existing grants.

## Upstream source notices

"""
    for s in sources:
        notice += f"- {s['id']}: {s['license']}; {s['attribution']}. {s['license_url']}\n"
    notice += f"\n## Model\n\nBiolink Model {manifest['extra'].get('model_version', 'unspecified')} retains Apache-2.0. See biolink-model.LICENSE.\n"
    # A fresh path is required; failed preparation may be inspected but is never uploaded.
    staging.mkdir(parents=True)
    for name in files:
        source = run / name if (run / name).is_file() else run / Path(name).parent / f"biolink_{Path(name).stem}.parquet"
        target = staging / name
        target.parent.mkdir(exist_ok=True)
        shutil.copyfile(source, target)
    (staging / "README.md").write_text(card)
    (staging / "LICENSE.md").write_text(notice)
    shutil.copyfile(root / "LICENSE", staging / "POLYFORM-NONCOMMERCIAL-1.0.0.md")
    shutil.copyfile(run / "run_manifest.json", staging / "run_manifest.json")
    for name in ("sources.yaml", "graph.yaml", "predicates.yaml", "biolink-model.LICENSE"):
        shutil.copyfile(root / "config" / name, staging / name)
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
                             "edges/*.parquet", "provenance/*.parquet", "schema/*.parquet",
                             "amalgam.parquet", "biolinkamalgam.parquet", "crossrefs.parquet"],
            commit_message="Publish validated manifest-only graph with upstream terms preserved",
        )
        print(api.dataset_info("SkyeAv/amalgam").sha, flush=True)


if __name__ == "__main__":
    main()
