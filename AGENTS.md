# Amalgam

A biomedical metaontology integrating entity identifiers, names and typed cross-references across source
ontologies, organized by Biolink class. Typed associations are not equivalence assertions.

A Spark/Scala pipeline that turns BABEL outputs (plus your own ontology tables and
hand-curated manual entries) into **class-split parquet files** publishable as a Hugging
Face dataset (`SkyeAv/amalgam`), with one hard invariant:

> Within a given **class × taxon scope**, a synonym belongs to exactly **one** CURIE.

The public source repository is `https://github.com/SkyeAv/Amalgam`. The Scala package and Mill module are
`amalgam`; source and test code live under `src/amalgam/` and `test/src/amalgam/`.

The dataset ships **original strings** with junk filtered out. Legacy clique exports remain strip-only. The
edge-first `graphRun` pipeline owns Tablassert-compatible Porter2 normalization, level-one/level-two keys and
admission rules; normalization never changes identity or merges vertices.

## Layout

- `src/amalgam/schema/Schemas.scala` — explicit StructTypes for every file shape
  read or written. Never use Spark schema inference.
- `src/amalgam/config/Config.scala` — loads `config/*.yaml` (taxa, filters,
  promoted prefixes, download, profiles) and owns taxon bucketing.
- `src/amalgam/ingest/` — `SnapshotProvider` (remote listing vs fixtures),
  `SnapshotFiles` (split-parts XOR whole-file selection, aria2 leftover exclusion),
  `BulkDownloader` (`aria2` default / `jdk-chunked` / `jdk`; one bulk invocation for the
  whole snapshot, HEAD-based skip of completed files).
- `src/amalgam/source/` — `SynonymSource` plugin base, BABEL compendia/synonyms
  readers, custom TSV/JSONL ontologies, manual `.ndjson` entries (BABEL PR #887 shape,
  priority 0 = overrides), `GtdbSource` (GTDB metadata TSVs, BABEL PR #978 port), and
  `Registry` (lists sources, unions + consolidates by clique leader; lowest-priority
  non-null preferred name wins).
- `src/amalgam/transform/` — `NameKey` (strip/clean plus Tablassert-compatible Porter2 L1/L2 for graphRun),
  `TermGates` (junk admission gates from filters.yaml), `Filters` (category/prefix/taxon
  drops), `CliqueMerge` (preferred-name clique merging), `Uniqueness` (arbitration).
- `src/amalgam/export/` — `Parquet` (single-file binary concat), `Tsv`
  (header-aware concat), `Manifest` (run metrics), `DatasetCard` (HF README.md with
  YAML frontmatter, generated per run).
- `src/amalgam/Pipeline.scala` + `Main.scala` — stage orchestration + mainargs
  CLI (`run`, `bench`, `benchDownload`).
- `config/` — `taxa.yaml`, `filters.yaml`, `promote_prefixes.yaml`, `download.yaml`,
  `profiles.yaml`. Big, reviewable decisions live here, not in code. Every entry carries
  a why-comment. **YAML gotcha: quote bare `null`/`true`/`false` scalars in lists** (a
  plain `- null` parses to a null element, not the string).
- `test/` — utest suites + fixture snapshot (`test/resources/snapshots/mini`), custom
  ontology (`test/resources/custom/mini.tsv`), manual entries (`manual.ndjson`).

## Legacy local clique output

Legacy `run` local subset `cliques`: `cliques/<class>.parquet`, one split per Biolink class
(snake_case without `biolink:`, e.g. `small_molecule`). Schema exactly:

```
CURIE: string, PREFERRED_NAME: string, CLASS: string, SYNONYMS: array<string>, TAXA: array<string>
```

One row per surviving clique leader. A clique whose names all lost arbitration (or failed
the gates) still gets a row with empty SYNONYMS. Beside it: local `run_manifest.json`,
generated local `README.md` and `LICENSE.md` upstream data terms. `conflicts.tsv` + `merges.tsv` (full audit) are
opt-in via `--audit` — at BABEL scale they are hundreds of GB and unwritable in practice.

## Invariants and rules (do not break)

- **No conflation, ever.** `synonyms-conflated/` and `*Conflated*` files are excluded in
  both the remote listing and the synonym reader. Drug/chemical and gene/protein cliques
  stay distinct (unlike Tablassert's fullmap).
- **Taxon bucketing.** Only taxa in `config/taxa.yaml` `major_taxa` get their own scope;
  the long tail shares `__OTHER_TAXA__`, no-taxon cliques share `__NO_TAXON__`. The same
  name MAY recur across categories or taxa.
- **Taxon allowlist** (`taxa.yaml` `taxon_allowlist`, Tablassert fullmap
  `retain_for_taxon_allowlist` parity): when non-empty, cliques whose valid taxa
  (positive NCBITaxon ids) are all outside the list are dropped at ingest; taxonless and
  biolink:OrganismTaxon cliques are always kept. `validate` fails if any shipped
  non-OrganismTaxon row with TAXA has no allowlisted taxon.
- **Taxon inference** (`config/curie_taxa.yaml`, `TaxonInference`): BABEL leaves most
  Ensembl-only and MOD-only gene/protein cliques taxonless, which would let them bypass the
  allowlist. Cliques with NO valid taxon take the union of taxa of their single-species
  identifiers (MGI, RGD, ZFIN, FB, WormBase, SGD, HGNC; Ensembl stable-id species prefixes,
  bare `ENS` = human), then the allowlist is re-applied. Existing taxa never change;
  multi-species namespaces (UMLS, MESH, PR, UniProtKB, NCIT) are never mapped. Runs after
  the ingest cache, so edits never invalidate it. Inferred taxa also move a clique out of
  `__NO_TAXON__` into its (major or long-tail) taxon scope for merge/arbitration.
  `--no-taxon-inference` disables it.
- **TAXA column** ships each row's valid NCBITaxon CURIEs, sorted; empty = taxonless.
- **Legacy clique stemming boundary.** Legacy merge and arbitration keys are strip-only (trim, lowercase, drop
  non-word chars, collapse whitespace). Inflections ("glucose"/"glucoses") stay distinct there. GraphRun uses the
  pinned Porter2 rules in `config/text.yaml`. Output names and synonyms always keep ORIGINAL strings.
- **Junk gates are filters, not NLP** (`TermGates` on the quote-stripped lowercase
  cleaned form): banned substrings (`language`, `uncharacterized`, `hypothetical`),
  exact-match dead terms, numeric junk incl. decimals (`0.5`, `1.05` — these acquire
  garbage UMLS CURIEs upstream). All lists live in `config/filters.yaml`.
- **Winner order** (merge and arbitration): preferred-name match → most synonyms →
  identifier count → source priority (lower wins; manual/custom 0, BABEL 10) → smallest
  CURIE. Total order, so reruns reproduce.
- **Identifier promotion**: `config/promote_prefixes.yaml` defaults to quoted `'*'`: every leader and equivalent
  CURIE becomes a synonym, matching fullmap `process_row`. Never promote bare local IDs. Runs after the ingest
  cache for all sources. Explicit prefixes restrict promotion.
- **Preferred names**: before merge/arbitration, a CURIE-like or missing preferred name falls back to the first
  sorted, gate-admitted non-CURIE synonym. Human-readable names stay unchanged; identifier-only cliques retain
  their original preferred name.
- **Dropped by default** (filters.yaml): `biolink:Publication` (PMID/doi/PMC titles) and
  `biolink:Agent` (BABEL carries it only as leftover-UMLS organization cliques — no
  ROR/GRID/ORCID/ISNI/VIAF exist in BABEL, verified against the 2025mar31/2026jul22
  snapshots; `drop_curie_prefixes_by_category` is the mechanism if a future source mixes
  persons and institutes).
- **Pure DataFrame transforms**: CliqueMerge/Uniqueness take and return DataFrames; no
  driver-side collection of clique data.
- **Tests are offline by construction**: `FixtureSnapshotProvider` throws on non-local
  paths. Never add a test that needs the network; DownloadSuite uses an in-JVM
  `com.sun.net.httpserver` fake (live aria2 test self-skips when aria2c is absent).
- **Fixture fidelity**: `test/resources/snapshots/mini/compendia/Gene.txt` line 1 is the
  verbatim G6PC1 clique from BABEL's docs/DataFormats.md. Keep fixture rows faithful to
  real BABEL shapes; test copies of configs live in `test/resources/config/` (keep in
  sync with `config/`).
- **No effect systems** (no cats-effect/ZIO) — JDK concurrency only.
- Scaladoc comments must not contain `*/` — write `compendia/ .txt`-style paths as
  `` `.txt` `` instead of `/*.txt`.

## Build & test

Mill 1.x, Scala 2.13.16, Spark 4.0.1. Mill defaults to `<module>/src`; this repo keeps
the flat `src/` + `test/` layout via `moduleDir` overrides in `build.mill` — don't "fix"
that by moving directories.

- `make setup` — resolve deps, compile everything
- `make test` — offline test suite (parallel forked JVMs)
- `make lint` / `make fix` — scalafix (OrganizeImports, RemoveUnused, DisableSyntax) +
  scalafmt check / apply
- `make check` — lint + tests (the quality gate)
- `make test-cluster` — local standalone Spark master+worker, sets
  `AMALGAM_SPARK_MASTER` (activates ClusterSuite)

**This laptop (30GB) cannot run full builds or heavy test shards** — run them on
wenceslaus (80 cores / 187GB; mill, Spark 4.0.1, aria2 are in its home-manager profile;
`rebuild` = `home-manager switch --flake /local_raid1/sgoetz/home-manager#sgoetz`).
Long remote jobs go in tmux (the jump path idle-kills SSH masters). Dev loop: edit
locally, `rsync -az --delete --exclude out/ --exclude .git/ --exclude data/`
to `/local_raid1/sgoetz/Code/ISB/Amalgam/`, run the gate in tmux.

## Run

- `make run ARGS="run --babel <dir> --out out/run1"` — pipeline against a local snapshot
- `make run ARGS="run --download 2026jul22 --snapshot-dir <dir> --profile wenceslaus --out out/run1"` —
  bulk-download a BABEL snapshot first (aria2, resumable; NOT into out/, mill wipes it)
- `make run ARGS="run --babel <dir> --sample 200000 --out out/sample"` — fast iteration:
  caps raw rows per source before parsing
- `make run ARGS="run --babel <dir> --ingest-cache data/ingest-cache --out out/run1"` —
  materialize the consolidated clique table once; reruns with the same snapshot files +
  ingest-affecting config (taxa allowlist, promoted prefixes, category/prefix drops,
  sample size) read the parquet cache in seconds. Name-gate edits in `filters.yaml`
  live in the arbitrate stage and never invalidate the cache, so the loop
  "edit a gate/stopword list -> rerun" costs minutes, not an hour.
- `make run ARGS="run --download 2026jul22 --snapshot-dir <dir> --gtdb <dir> --out out/run1"` —
  include GTDB taxon cliques (drop GTDB `bac120`/`ar53` metadata `.tsv[.gz]` files into
  `<dir>`; read by column name, so reduced-column files are fine)
- `make run ARGS="validate --out <run-dir> --profile wenceslaus"` — pre-publication
  sanity checks (schema, CURIE uniqueness, one-CURIE-per-(class, synonym), dropped
  classes/gates actually absent); exit 1 on any failure
- `make run ARGS="benchDownload --url <big-file-url> --out /tmp/dlbench"` — time aria2 vs
  jdk-chunked vs jdk on a real file (evidence for `config/download.yaml`)

## Adding your own data

Drop files into a directory and pass `--custom <dir>`:

- `.tsv` — `curie\tlabel\tsynonyms\tcategory\ttaxa` (pipe-separated lists)
- `.jsonl` — `Schemas.custom` rows
- `.ndjson` — manual entries (BABEL PR #887 shape: `curie`, `type`, `preferred`,
  `alternatives`, optional `equivalents` for multi-CURIE cliques, optional `taxa`).
  Priority 0 — manual entries override BABEL (preferred name + arbitration tiebreaks).

Custom sources get priority 0 and outrank BABEL in arbitration. For anything more
complex, subclass `SynonymSource` and add one line to `Registry.forConfig`.

GTDB (BABEL PR #978 port, `--gtdb <dir>`): every `gtdb_taxonomy` rank becomes a
`GTDB:`-prefixed `biolink:OrganismTaxon` clique (`GTDB:s__Escherichia_coli`, display
name "Escherichia coli"). Species with an `ncbi_species_taxid` crossref into their
`NCBITaxon:` clique as an identifier and as a `GTDB:`-prefixed SYNONYM (the export schema
has no identifiers column, so the crossref rides in SYNONYMS like INCHIKEY promotion) —
AT MOST ONE GTDB species per NCBI species taxid (alphabetically first wins); the rest
stay GTDB singletons, because two GTDB species sharing one taxid must never merge.

## Additional sources and conservative merges

- `--clinvar <variant_summary.txt.gz>` adds separate CLINVAR variations and DBSNP rs loci; one rsID may reference
  multiple alleles. SequenceVariant cliques never merge by preferred name.
- `scripts/fetch-obo.sh <dir>` downloads `config/obo_sources.yaml`; `--obo <dir>` adds active own-prefix terms, EXACT
  synonyms and alt_ids. Config categories/licenses checked against Biolink 4.4.6 and OBO Foundry; gaps documented there.
- Legacy `run` writes local `cliques` and `crossrefs` subsets, never HF artifacts. Typed associations are written one file/split per source
  as `crossrefs/<source>.parquet` (`clinvar`, `obo_mp`, etc.), uppercase columns `SUBJECT,PREDICATE,OBJECT`.
  Source lives in the split name, not the parquet. With no edges, a schema-bearing zero-row `empty` split keeps
  the subset declared (`datasets` requires streaming mode to load the zero-row split). Not equivalence;
  edges retain pre-merge source IDs. No association enters synonyms/merges.
- Publishing uploads only exact card-declared files and upstream `LICENSE.md`; it removes obsolete data in the same
  commit. PolyForm Noncommercial 1.0.0 covers code and original compilation rights, not upstream data.
  Preserve upstream licenses, attribution and independently available rights. Per-name provenance is unavailable; prefix filtering alone
  cannot prove licensing compliance. Confirm redistribution authorization before public publication.
- Core ingest cache excludes additive ClinVar/OBO; a prefix clash fails loudly. Additional sources are fresh each run.
- CliqueMerge vetoes any preferred-name group with disjoint identifiers under a shared namespace. Distinct PubChem CIDs
  or species-specific NCBIGene ids must not merge because of labels alone.

## Manifest-only compact graph

- `graphDownload` installs only SHA-256-pinned reviewed sources. `graphRun` never reads mixed BABEL exports.
- `config/model.yaml` pins Biolink 4.4.6 and its exact SHA-256; tests validate the production predicate map against it.
- `config/graph.yaml` schema version 6 declares `relations`, `attributes`, `categories`, `predicates` and `taxa`;
  `ontology.yaml`, `transforms.yaml` and `text.yaml` pin the vocabulary, 59-to-25 predicate map and text policy.
- Every vertex has a deterministic full UUIDv5 under the committed AMALGAM namespace. Integer dictionary IDs are not
  vertex identities. There is no nodes or source/licensing parquet.
- In the local schema-6 intermediate, `relations` stores full subject UUIDs and predicate IDs. Ordinary objects use full UUIDs. `has-category`, `in-taxon`
  and `never-in-taxon` use null OBJECT_ID plus CATEGORY_ID or TAXON_ID; loaders resolve those dictionary VERTEX_IDs.
- Only the first 25 taxa in the Tablassert-derived `config/taxa.yaml` allowlist are retained, in that exact order.
  Genes outside that set, nonselected taxon vertices and their incident edges are removed. Taxon IDs 1-25 are
  rank-local; UUIDs are stable.
- Attributes store original values plus Tablassert-compatible L1/L2. Category and predicate definitions also become
  attributes. Two-pass scoped arbitration never merges vertices.
- The local intermediate writes exactly 31 parquet files with kebab-case predicate filenames and singleton dictionaries.
  `vertex-ids.tsv` and `conflicts.tsv` are local audit files and are never published. The complete final graph uses unmodified PolyForm
  Noncommercial 1.0.0 in LICENSE.md; required source notices are separate in NOTICES.md.
- Graph validation rejects UUID collisions, dangling endpoints or dictionary keys, invalid object-column nullability,
  missing categories/names and predicate-kind mismatches. Never collect full graph data on the driver.
- `scripts/graph_provenance_hf.py` validates model/source pins, local parquet types and footer counts, legal files
  and exact taxon order before publication. It stages metadata only, never baseline graph artifacts.
- `scripts/compact_graph_hf.py` owns the sole HF encoding and publisher. It converts the 31 local tables to int32
  references and adds typed `vertices.parquet` and `conflicts.parquet`, for 33 canonical parquet files at normal
  paths. Global int32 IDs follow `(KIND, KEY)` order and are not identities; vertex `VERTEX_ID` is unannotated
  binary16 UUID bytes. Full row-equivalence validation and a smaller total payload are mandatory. TSV parsing
  preserves Spark 4.0.1 literal unquoted backslashes and backslash-escaped quoted fields, including quoted LF.
  Vertex audit names must match baseline `has-name`; dictionary display names are independent baseline literals.
- HF configs are exactly `relations`, `attributes`, `categories`, `predicates`, `taxa`, `vertices`, `conflicts`;
  `compact_` prefixes and `compact/` paths are forbidden. Publication requires explicit approval and the expected
  parent revision. One atomic commit replaces old parquet paths and deletes `compact/*` and noncanonical
  parquet/TSV artifacts while preserving legal/source metadata. Post-upload checks reject any remaining
  noncanonical data. The old clique/crossref and schema-6 HF publishers are removed.
