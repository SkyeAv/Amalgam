# Compact Graph Parquet Schema Audit

## Purpose and scope

Define **Amalgam as an edge-first metaontology optimized for TigerGraph**, not an OLAP node-table layout. The Hugging Face target remains **`SkyeAv/amalgam`**.

There is **no nodes parquet**. Vertices are derived from edge endpoints. Names, synonyms, categories, taxa, classes, predicates, and definitions are represented through edges or small dictionaries.

The five parquet table families are `relations`, `attributes`, `categories`, `predicates`, and `taxa`. This is the approved `graphRun` design; publication still requires explicit approval.

## YAML formatting and linting

Use both tools for distinct jobs: **Prettier 3.6.2** formats authored YAML and YAML code blocks embedded in Markdown; **yamllint 1.38.0** checks standalone YAML syntax and style with warnings promoted to errors. Yamllint does not replace strict SnakeYAML parsing for unknown fields, required fields, semantic types, references, or hashes.

Use Prettier as the single formatter for YAML files and YAML code blocks embedded in Markdown. Pin it as an exact development dependency with a lockfile; do not depend on a globally installed version.

`.prettierrc.yaml`:

```yaml
printWidth: 120
tabWidth: 2
useTabs: false
singleQuote: true
proseWrap: preserve
trailingComma: none
endOfLine: lf
```

Add `.yamllint.yaml` with a 120-character line limit, duplicate-key and trailing-space errors, one-space comments, and document markers disabled to match existing files. Prettier owns indentation because its expanded flow mappings differ from yamllint's indentation rules; yamllint's duplicate indentation check is disabled. Exclude the three vendored Biolink model paths using the same patterns as `.prettierignore`; formatting or changing those files would invalidate their pinned checksums.

```yaml
extends: default
ignore: |
  config/biolink-model-*.yaml
  test/resources/config/biolink-model-*.yaml
  test/resources/model/biolink-model-*.yaml
rules:
  document-start: disable
  document-end: disable
  indentation: disable
  line-length: { max: 120 }
  key-duplicates: enable
  trailing-spaces: enable
  braces: { min-spaces-inside: 0, max-spaces-inside: 1 }
  brackets: { min-spaces-inside: 0, max-spaces-inside: 1 }
  quoted-strings: disable
  comments: { min-spaces-from-content: 1 }
```

Add these repository scripts. Invoke yamllint and the Prettier check from `make lint` and `make check`; invoke only Prettier write mode from `make fix`, because yamllint does not rewrite files:

```bash
npx prettier --write .prettierrc.yaml .yamllint.yaml "config/**/*.{yaml,yml}" "test/resources/config/**/*.{yaml,yml}" "plans/**/*.md"
npx prettier --check .prettierrc.yaml .yamllint.yaml "config/**/*.{yaml,yml}" "test/resources/config/**/*.{yaml,yml}" "plans/**/*.md"
uv run --with yamllint==1.38.0 yamllint --strict --config-file .yamllint.yaml .prettierrc.yaml .yamllint.yaml config test/resources/config
```

Add these patterns to `.prettierignore` so formatting never invalidates the vendored model checksums:

```text
config/biolink-model-*.yaml
test/resources/config/biolink-model-*.yaml
test/resources/model/biolink-model-*.yaml
```

Prettier preserves concise flow mappings where they fit and expands long collections predictably. Keep one term per entry, two-space indentation, quoted strings only where required or selected by the formatter, and no alternate hand-written YAML layout. The plan's YAML blocks are formatted with the same command. Yamllint checks the standalone YAML files; embedded Markdown blocks remain covered by Prettier and strict parser/schema tests.

## TigerGraph-oriented model

- Every vertex uses a full, deterministic 128-bit UUIDv5 ID under the committed AMALGAM namespace.
- `relations` stores vertex-to-vertex edges.
- `attributes` stores vertex-to-literal edges for names and synonyms.
- `categories`, `predicates`, and `taxa` retain small integer lookup keys plus a full UUID `VERTEX_ID`. Lookup keys are not vertex identities.
- Every vertex receives a `has-category` relation and a `has-name` attribute, so no isolated vertex disappears without a nodes file.
- Category and predicate vertices participate in `subclass-of` hierarchy edges.
- No nested structs or array columns are required by the TigerGraph loaders.

### Full UUID namespace and derivation

Commit the AMALGAM namespace UUID `162143c9-fcda-461a-8859-b1ac5d87a9d0`. Generate every vertex UUID using RFC-compatible UUIDv5 over the UTF-8 bytes of `kind + NUL + canonical-key`. Never truncate the UUID or convert it to a numeric counter.

| Kind        | Canonical key                                        | Example resulting UUID                 |
| ----------- | ---------------------------------------------------- | -------------------------------------- |
| `entity`    | Original canonical entity CURIE, e.g. `DOID:0001816` | `eb7981fc-d84e-592b-91f4-96a31973f3fe` |
| `category`  | Stable PascalCase class name, e.g. `Disease`         | `8220e215-fd5c-5335-9882-adcd0fe5b1c5` |
| `predicate` | Stable kebab-case predicate name, e.g. `subclass-of` | `6e033989-b9b7-5281-8604-bec4c3a463be` |
| `taxon`     | Canonical taxon CURIE, e.g. `NCBITaxon:9606`         | `c23f8c50-1865-5d72-a00c-d36300d68e9c` |

A taxon referenced by an entity or an edge always uses the `taxon` derivation, never a second `entity` identity. Pin `com.fasterxml.uuid:java-uuid-generator:5.2.0` in `build.mill`; use `Generators.nameBasedGenerator(namespace).generate(name)` and verify these vectors against an independent UUIDv5 implementation. Do not substitute Java's UUIDv3 generator or truncate random UUIDs. Rapid random allocation is superseded by deterministic namespace-based generation.

Store canonical lowercase, hyphenated UUID strings in parquet for TigerGraph `STRING` primary IDs. Preserve all 128 bits, including UUID version and variant bits. The namespace, kind tags, UTF-8 encoding, separator, and canonical-key rules are a versioned identity contract; changing them would change identities. Detect duplicate UUIDs for different canonical keys and fail the build.

## Top-25 taxon transform

1. Count distinct genes per taxon from pinned NCBI `gene_info` using distributed aggregation.
2. Select 25 taxa by descending gene count, breaking ties by numeric NCBI taxon ID.
3. Assign taxon dictionary IDs `1–25` in ranked order and derive each stable `VERTEX_ID` from its canonical taxon CURIE.
4. Retain only these 25 taxon vertices and their metadata.
5. Retain only genes assigned to one of the 25 taxa.
6. Emit `in-taxon` relations only for retained taxa. Remove all other taxon references and all edges incident to removed genes or taxon vertices.
7. Do not select one taxon from a conflicting multi-taxon record; fail that record for audit.

This filters both gene inclusion and taxonomy vocabulary. It does not silently delete non-gene, non-taxon entities solely because they lack an `in-taxon` edge.

## YAML: parquet layouts — `config/graph.yaml`

```yaml
schema_version: 6
vertex_id:
  type: string
  format: uuid
  version: 5
  namespace: 162143c9-fcda-461a-8859-b1ac5d87a9d0
  global: true
  generator: namespace-and-canonical-key
  name_encoding: utf-8
  name_separator: nul
  truncate: false
outputs:
  - name: relations
    directory: relations
    partition_by: PREDICATE_ID
    columns:
      - { name: SUBJECT_ID, type: string, nullable: false }
      - { name: PREDICATE_ID, type: int, nullable: false }
      - { name: OBJECT_ID, type: string, nullable: true }
      - { name: CATEGORY_ID, type: int, nullable: true }
      - { name: TAXON_ID, type: int, nullable: true }
  - name: attributes
    directory: attributes
    partition_by: PREDICATE_ID
    columns:
      - { name: SUBJECT_ID, type: string, nullable: false }
      - { name: PREDICATE_ID, type: int, nullable: false }
      - { name: VALUE, type: string, nullable: false }
      - { name: L1, type: string, nullable: true }
      - { name: L2, type: string, nullable: true }
  - name: categories
    directory: categories
    partition_by: ''
    columns:
      - { name: ID, type: int, nullable: false }
      - { name: VERTEX_ID, type: string, nullable: false }
      - { name: NAME, type: string, nullable: false }
      - { name: DEFINITION, type: string, nullable: false }
  - name: predicates
    directory: predicates
    partition_by: ''
    columns:
      - { name: ID, type: int, nullable: false }
      - { name: VERTEX_ID, type: string, nullable: false }
      - { name: NAME, type: string, nullable: false }
      - { name: KIND, type: string, nullable: false }
      - { name: DEFINITION, type: string, nullable: false }
  - name: taxa
    directory: taxa
    partition_by: ''
    columns:
      - { name: ID, type: int, nullable: false }
      - { name: VERTEX_ID, type: string, nullable: false }
      - { name: NAME, type: string, nullable: false }
      - { name: RANK, type: string, nullable: false }
```

`relations` and `attributes` use kebab-case parquet filenames derived from predicate names. HF split identifiers use underscores because Hugging Face split names do not permit hyphens. Singleton dictionary files are `categories/categories.parquet`, `predicates/predicates.parquet`, and `taxa/taxa.parquet`; `all` is not used as a split convention.

## YAML: categories and predicates — `config/ontology.yaml`

```yaml
schema_version: 3
model_version: 4.4.6
classes:
  - { id: 1, name: Category, parent: Entity, definition: 'A class in the Amalgam metaontology.' }
  - { id: 2, name: Predicate, parent: Entity, definition: 'A relationship type in the Amalgam metaontology.' }
  - { id: 3, name: Entity, parent: null, definition: 'Root class for entities and informational relationships.' }
  - {
      id: 4,
      name: NamedThing,
      parent: Entity,
      definition: 'A databased entity or concept and the fallback entity category.'
    }
  - {
      id: 5,
      name: BiologicalEntity,
      parent: NamedThing,
      definition: 'A biological substance or product of a biological process.'
    }
  - {
      id: 6,
      name: OrganismalEntity,
      parent: BiologicalEntity,
      definition: 'An organism, population, clade, or part of an organism.'
    }
  - {
      id: 7,
      name: AnatomicalEntity,
      parent: OrganismalEntity,
      definition: 'A biological structure at or above protein-complex granularity.'
    }
  - {
      id: 8,
      name: GrossAnatomicalStructure,
      parent: AnatomicalEntity,
      definition: 'An anatomical structure composed of more than one cell.'
    }
  - {
      id: 9,
      name: DiseaseOrPhenotypicFeature,
      parent: BiologicalEntity,
      definition: 'A disease or an individual phenotypic feature.'
    }
  - {
      id: 10,
      name: Disease,
      parent: DiseaseOrPhenotypicFeature,
      definition: 'A disposition to undergo pathological processes in an organism.'
    }
  - {
      id: 11,
      name: PhenotypicFeature,
      parent: DiseaseOrPhenotypicFeature,
      definition: 'An observable characteristic of an organism or its parts.'
    }
  - {
      id: 12,
      name: Gene,
      parent: BiologicalEntity,
      definition: 'A genomic region capable of encoding a functional transcript.'
    }
  - {
      id: 13,
      name: SequenceVariant,
      parent: BiologicalEntity,
      definition: 'A sequence or genome exhibiting one or more sequence alterations.'
    }
  - {
      id: 14,
      name: PosttranslationalModification,
      parent: BiologicalEntity,
      definition: 'A chemical modification of a polypeptide after translation.'
    }
  - { id: 15, name: LifeStage, parent: OrganismalEntity, definition: 'A stage of organismal development or growth.' }
  - { id: 16, name: OrganismTaxon, parent: NamedThing, definition: 'A classification of a set of organisms.' }
  - { id: 17, name: OntologyClass, parent: null, definition: 'A concept or class in an ontology or vocabulary.' }
  - { id: 18, name: TaxonomicRank, parent: OntologyClass, definition: 'A rank within a taxonomic classification.' }
  - {
      id: 19,
      name: Procedure,
      parent: NamedThing,
      definition: 'A series of actions conducted in a certain order or manner.'
    }
predicate_defaults:
  parent: related-to
predicates:
  - {
      id: 100,
      name: related-to,
      kind: relation,
      parent: null,
      definition: 'Generic association between two named things.'
    }
  - { id: 101, name: subclass-of, kind: relation, definition: 'A class or predicate specializes another.' }
  - { id: 102, name: has-category, kind: relation, definition: 'A vertex belongs to the indicated category.' }
  - {
      id: 103,
      name: in-taxon,
      kind: relation,
      definition: 'An entity is classified in one of the retained top 25 taxa.'
    }
  - {
      id: 104,
      name: never-in-taxon,
      kind: relation,
      definition: 'An entity never occurs in the indicated retained taxon.'
    }
  - {
      id: 105,
      name: database-cross-reference,
      kind: relation,
      definition: 'Database cross-reference association, not equivalence.'
    }
  - { id: 106, name: replaced-by, kind: relation, definition: 'A term or record is replaced by another.' }
  - {
      id: 107,
      name: part-of,
      kind: relation,
      definition: 'An entity, stage, component, or disease process is part of another.'
    }
  - {
      id: 108,
      name: derives-from,
      kind: relation,
      definition: 'An entity materially derives or develops from another.'
    }
  - {
      id: 109,
      name: precedes,
      kind: relation,
      definition: 'A process precedes another, with immediacy details intentionally condensed.'
    }
  - {
      id: 110,
      name: occurs-in,
      kind: relation,
      definition: 'An entity or process occurs, exists, or is realized in another context.'
    }
  - {
      id: 111,
      name: has-characteristic,
      kind: relation,
      definition: 'An entity has a characteristic, modifier, or qualifier.'
    }
  - { id: 112, name: has-input, kind: relation, definition: 'A process has a continuant as input.' }
  - { id: 113, name: has-output, kind: relation, definition: 'A process has a continuant as output.' }
  - {
      id: 114,
      name: responds-to,
      kind: relation,
      definition: 'A realizable entity responds to an entity or environmental stimulus.'
    }
  - {
      id: 115,
      name: disease-location,
      kind: relation,
      definition: 'A disease has features or inflammation at an anatomical location.'
    }
  - { id: 116, name: disease-feature, kind: relation, definition: 'A disease has or shares the indicated feature.' }
  - {
      id: 117,
      name: disease-cause,
      kind: relation,
      definition: 'A disease has a condensed causal, mutational, developmental, or structural basis.'
    }
  - {
      id: 118,
      name: disease-effect,
      kind: relation,
      definition: 'A disease triggers, disrupts, or causes dysfunction in another entity or process.'
    }
  - {
      id: 119,
      name: treated-by,
      kind: relation,
      definition: 'A disease or condition is treated by an intervention or substance.'
    }
  - { id: 120, name: avoided, kind: relation, definition: 'A behavior, medical action, or food is avoided.' }
  - { id: 121, name: transmitted-by, kind: relation, definition: 'A disease is transmitted by an organism.' }
  - {
      id: 122,
      name: has-infectious-agent,
      kind: relation,
      definition: 'A disease has a primary or reactivated infectious agent.'
    }
  - {
      id: 123,
      name: onset,
      kind: relation,
      definition: 'Disease onset has a condensed temporal relationship to a stage or process.'
    }
  - {
      id: 124,
      name: predisposes-toward,
      kind: relation,
      definition: 'An entity predisposes toward a disease or condition.'
    }
  - { id: 125, name: has-name, kind: attribute, definition: 'A vertex has the indicated preferred display name.' }
  - {
      id: 126,
      name: has-synonym,
      kind: attribute,
      definition: 'A vertex has the indicated synonym or alternative identifier string.'
    }
  - {
      id: 127,
      name: has-definition,
      kind: attribute,
      definition: 'A category or predicate vertex has its exact YAML definition.'
    }
```

`categories` and `predicates` must exactly match these YAML IDs, names, kinds, and definitions. YAML parents become direct `subclass-of` relations.

## YAML: requested transforms — `config/transforms.yaml`

```yaml
schema_version: 1
vertex_rules:
  category: { predicate: has-category, target: category-vertex }
  preferred_name: { predicate: has-name, target: literal }
  synonyms: { predicate: has-synonym, target: literal, one_edge_per_value: true }
  definitions: { predicate: has-definition, target: literal, one_edge_per_category_or_predicate: true }
  taxon: { predicate: in-taxon, target: taxon-vertex }
taxa:
  limit: 25
  selection: tablassert-experimental-taxa-order
  filter_genes: true
  filter_taxon_vertices: true
  drop_incident_edges: true
predicate_groups:
  - { to: derives-from, from: [derives-from, develops-from] }
  - { to: disease-location, from: [disease-location, inflammation-site] }
  - { to: has-input, from: [has-input] }
  - { to: has-output, from: [has-output] }
  - { to: has-output, from: [output-of], reverse: true }
  - { to: part-of, from: [part-of, substage-of, disease-progression-part] }
  - { to: part-of, from: [has-part, contains], reverse: true }
  - { to: in-taxon, from: [in-taxon, only-in-taxon] }
  - { to: never-in-taxon, from: [never-in-taxon] }
  - { to: related-to, from: [related-to] }
  - { to: subclass-of, from: [subclass-of, has-functional-parent] }
  - { to: treated-by, from: [treated-by] }
  - { to: treated-by, from: [therapeutic-use], reverse: true }
  - { to: database-cross-reference, from: [database-cross-reference] }
  - { to: replaced-by, from: [replaced-by] }
  - { to: occurs-in, from: [realized-in, happens-during, exists-during, occurs-at] }
  - { to: avoided, from: [avoided-behavior, avoided-medical-action, avoided-food] }
  - {
      to: has-infectious-agent,
      from: [has-infectious-agent, has-primary-infectious-agent, caused-by-latent-reactivation]
    }
  - {
      to: disease-cause,
      from:
        [
          disease-basis-accumulation,
          disease-basis-development,
          germline-gain-of-function-basis,
          germline-mutation-basis,
          somatic-mutation-basis,
          disease-dysfunction-basis,
          caused-by-disruption,
          arises-from-feature,
          arises-from-structure-change
        ]
    }
  - { to: disease-feature, from: [disease-major-feature, disease-shares-features, disease-has-feature] }
  - { to: disease-effect, from: [disease-triggers, causes-disruption, causes-dysfunction] }
  - { to: onset, from: [onset-before, onset-during-or-after] }
  - { to: predisposes-toward, from: [predisposes-toward] }
  - { to: has-characteristic, from: [has-characteristic, has-modifier] }
  - { to: has-characteristic, from: [characteristic-of], reverse: true }
  - { to: precedes, from: [immediately-precedes] }
  - { to: precedes, from: [preceded-by, immediately-preceded-by], reverse: true }
  - { to: transmitted-by, from: [transmitted-by] }
  - { to: responds-to, from: [realized-in-response-to-entity, realized-in-response-to-stimulus] }
```

Every original predicate must match exactly one group. Reversal swaps subject and object before ID assignment. Unmapped predicates fail. Condensation is intentionally lossy in qualifier detail and is recorded in the predicate definitions.

## YAML: text processing — `config/text.yaml`

```yaml
schema_version: 1
locale: ROOT
compatibility:
  repository: SkyeAv/Tablassert
  commit: 1285c690b6a88b42820535472ac1364010a99988
  normalizer: rust/src/nlp.rs#normalize_l1
  level_two_and_gates: rust/src/fullmap.rs#emit_term
  rust_stemmers: 1.2.0
  parity: exact-utf8-bytes-for-retained-terms
preserve_original_values: true
strip:
  trim: true
  lowercase: true
  replace_non_word_with_space: true
  collapse_whitespace: true
  use: preferred-name-equality-only
clean:
  trim: unicode-whitespace
  duplicate_leading_quote: drop-one-character
  matching_quotes: strip-to-fixpoint
  duplicate_start_precedes_matching_quotes: true
  lowercase: unicode-full
l1:
  enabled: true
  input: cleaned-lowercase
  algorithm: porter2-snowball-english
  tokenize: unicode-whitespace
  stem_tokens: ascii-alphabetic-only
  pass_through_tokens: digits-punctuation-or-non-ascii
  token_order: utf8-byte-lexicographic
  token_duplicates: remove-after-stemming
  join: single-ascii-space
l2:
  enabled: true
  input: l1
  lowercase: false
  operation: filter-characters-not-replacement
  keep_regex: '[a-z0-9_]'
  stem: false
  token_qc: true
  dead_term_check: true
  emit_only_when_nonempty_admitted_and_different_from_l1: true
admission:
  reject_control_characters: [tab, carriage-return, line-feed]
  banned_substrings_pre_stem: [uncharacterized, hypothetical, language]
  dead_term_checks: [cleaned, l1, conditional-l2]
  dead_terms:
    - none
    - nan
    - na
    - 'null'
    - unknown
    - not applicable
    - p_value
    - variable
    - result
    - exposure
    - expression
    - symbol
    - the
    - and
    - for
    - with
    - other
    - others
    - general
    - common
    - type
    - group
    - classification
    - category
    - miscellaneous
    - various
  exclude_name_regex:
    - '^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$'
preferred_name:
  candidates: existing-name-and-admitted-synonyms
  exclude: curies-and-identifier-like-values
  quality: prefer-letter-rich-human-readable-text
  rank: longest-then-existing-name-then-casefolded-lexical
  fallback: full-vertex-uuid-as-text
arbitration:
  scope: [category, taxon]
  passes: [l1, conditional-l2]
  conditional_l2: nonempty-and-different-from-l1
  winner_order:
    - preferred-name-strip-match
    - most-synonyms
    - most-identifiers
    - internal-source-priority
    - smallest-upstream-curie
  duplicate_within_vertex: deduplicate-silently
  losing_synonyms: remove-from-losing-vertex
  vertices: never-merge
  conflicts: write-audit-tsv-outside-parquet
```

Restore the previous Snowball `EnglishStemmer` implementation with a `ThreadLocal` stemmer per executor thread. Port the exact pipeline from pinned Tablassert commit `1285c690b6a88b42820535472ac1364010a99988`: clean to a fixed point, Unicode lowercase, split on Unicode whitespace, stem only all-ASCII-alphabetic tokens with Porter2, sort UTF-8 bytes, deduplicate after stemming, and join with one ASCII space. Derive L2 by filtering **L1**, retaining only ASCII `[a-z0-9_]`; do not stem or lowercase again. Emit L2 only when it differs from L1 and passes Tablassert's `token_qc` and `is_dead_term` gates.

Check in a golden UTF-8 TSV produced by that Tablassert commit's `normalize_l1` and `level_two` functions, including Unicode, quote, whitespace, duplicate-token, punctuation, digit, sentinel, and empty-input cases. Scala unit tests must reproduce every byte; no network or Rust toolchain is needed during normal tests. Extra Amalgam admission gates may remove additional terms, but they must not change L1/L2 for any retained term. Normalization never changes vertex identity and never merges nodes. It controls admission, synonym deduplication/arbitration, preferred-name selection, and the L1/L2 keys stored on name/synonym edges.

Required compatibility examples:

| Input                    | Rule                                                                                  | Result                   |
| ------------------------ | ------------------------------------------------------------------------------------- | ------------------------ |
| `Glucose-6-Phosphatase`  | strip                                                                                 | `glucose 6 phosphatase`  |
| `"aspirin"`              | clean                                                                                 | `aspirin`                |
| `genes`                  | L1                                                                                    | `gene`                   |
| `oral aspirin`           | L1 token sorting                                                                      | `aspirin oral`           |
| `gene genes`             | L1 stemming, then duplicate removal                                                   | `gene`                   |
| `pancreatic cancer`      | L1 stemming and UTF-8 byte-sorted tokens                                              | `cancer pancreat`        |
| `pancreatic cancer`      | L2 filters the sorted L1                                                              | `cancerpancreat`         |
| `tnf-alpha`              | L1 punctuation-bearing token passes unstemmed                                         | `tnf-alpha`              |
| `tnf-alpha`              | L2                                                                                    | `tnfalpha`               |
| `ÄTHÉROGENIC`            | Unicode lowercase; non-ASCII token is not stemmed                                     | `äthérogenic`            |
| `"  Aspirin Oral  "`     | Quote cleaning, Unicode whitespace splitting, and L1 token sorting                    | `aspirin oral`           |
| `glucose` and `glucoses` | L1 may arbitrage synonyms, but strip-only preferred-name equality does not merge them | Vertices remain distinct |

Category definitions, predicate definitions, and metadata values retain their original text and are not stemmed.

## Parquet tables

### 1. `relations`

**Layout:** `relations/<kebab-case-predicate>.parquet`

| Column         | Type     | Nullable | Meaning                                                                                                  | Example                                |
| -------------- | -------- | -------- | -------------------------------------------------------------------------------------------------------- | -------------------------------------- |
| `SUBJECT_ID`   | `string` | No       | Full subject UUID                                                                                        | `eb7981fc-d84e-592b-91f4-96a31973f3fe` |
| `PREDICATE_ID` | `int`    | No       | Compact lookup key joining `predicates.ID`                                                               | `101` for subclass-of                  |
| `OBJECT_ID`    | `string` | Yes      | Full object UUID on ordinary relations; null when a category or taxon dictionary key supplies the object | `8220e215-fd5c-5335-9882-adcd0fe5b1c5` |
| `CATEGORY_ID`  | `int`    | Yes      | Nonnull only on `has-category`; joins `categories.ID`, while `OBJECT_ID` is null                         | `10` for Disease                       |
| `TAXON_ID`     | `int`    | Yes      | Nonnull only on `in-taxon` and `never-in-taxon`; joins `taxa.ID`, while `OBJECT_ID` is null              | `1`                                    |

Exactly one object representation is populated. Ordinary relations store `OBJECT_ID` and null dictionary keys. `has-category` stores only `CATEGORY_ID`; `in-taxon` and `never-in-taxon` store only `TAXON_ID`. The TigerGraph loader joins these compact keys to `categories.VERTEX_ID` or `taxa.VERTEX_ID` and creates an edge to that full UUID. This avoids repeating high-fanout category/taxon UUID strings without losing vertex identity.

There are 25 relation predicate splits: `related-to`, `subclass-of`, `has-category`, `in-taxon`, `never-in-taxon`, `database-cross-reference`, `replaced-by`, `part-of`, `derives-from`, `precedes`, `occurs-in`, `has-characteristic`, `has-input`, `has-output`, `responds-to`, `disease-location`, `disease-feature`, `disease-cause`, `disease-effect`, `treated-by`, `avoided`, `transmitted-by`, `has-infectious-agent`, `onset`, `predisposes-toward`.

### 2. `attributes`

**Layout:** `attributes/<kebab-case-predicate>.parquet`

| Column         | Type     | Nullable | Meaning                                                                                                                               | Example                                |
| -------------- | -------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------- |
| `SUBJECT_ID`   | `string` | No       | Full vertex UUID                                                                                                                      | `eb7981fc-d84e-592b-91f4-96a31973f3fe` |
| `PREDICATE_ID` | `int`    | No       | Compact lookup key joining `predicates.ID`                                                                                            | `125` for has-name                     |
| `VALUE`        | `string` | No       | Original literal value, with case preserved                                                                                           | `pancreatic cancer`                    |
| `L1`           | `string` | Yes      | Exact Tablassert `normalize_l1`: clean, Unicode lowercase, Porter2 ASCII-alpha tokens, UTF-8 sort/deduplicate/join; null for metadata | `cancer pancreat`                      |
| `L2`           | `string` | Yes      | Exact Tablassert `level_two(L1)`: filter to `[a-z0-9_]`; nonnull only if admitted and different from L1                               | `cancerpancreat`                       |

The three attribute splits are `has-name`, `has-synonym`, and `has-definition`.

- `has-name`: exactly one edge per vertex.
- `has-synonym`: one edge per distinct admitted synonym or alternative identifier, including original entity CURIEs. Predicate vertices never receive original predicate CURIEs as synonyms.
- `has-definition`: exactly one edge per category and predicate vertex, using the exact YAML definition.
  For `has-name` and `has-synonym`, `VALUE` preserves the original string. `L1` exactly matches Tablassert `normalize_l1` after admission. `L2` exactly matches Tablassert `level_two(L1)` and is populated only when nonempty, different from L1, and admitted by both `token_qc` and `is_dead_term`. Metadata attributes have null L1/L2.

### 3. `categories`

**Layout:** `categories/categories.parquet`

| Column       | Type     | Nullable | Meaning                                             | Example                                                           |
| ------------ | -------- | -------- | --------------------------------------------------- | ----------------------------------------------------------------- |
| `ID`         | `int`    | No       | Category dictionary lookup key, not vertex identity | `10`                                                              |
| `VERTEX_ID`  | `string` | No       | Full category UUID                                  | `8220e215-fd5c-5335-9882-adcd0fe5b1c5`                            |
| `NAME`       | `string` | No       | PascalCase category name                            | `Disease`                                                         |
| `DEFINITION` | `string` | No       | Exact YAML definition                               | `A disposition to undergo pathological processes in an organism.` |

Exactly 19 rows. Each row is also materialized into the TigerGraph model as `has-name` and `has-definition` edges on the category vertex. Querying the graph does not require reading this external dictionary.

### 4. `predicates`

**Layout:** `predicates/predicates.parquet`

| Column       | Type     | Nullable | Meaning                                              | Example                                     |
| ------------ | -------- | -------- | ---------------------------------------------------- | ------------------------------------------- |
| `ID`         | `int`    | No       | Predicate dictionary lookup key, not vertex identity | `101`                                       |
| `VERTEX_ID`  | `string` | No       | Full predicate UUID                                  | `6e033989-b9b7-5281-8604-bec4c3a463be`      |
| `NAME`       | `string` | No       | Kebab-case predicate name                            | `subclass-of`                               |
| `KIND`       | `string` | No       | `relation` or `attribute`                            | `relation`                                  |
| `DEFINITION` | `string` | No       | Exact YAML definition                                | `A class or predicate specializes another.` |

Exactly 28 rows: 25 relation predicates and 3 attribute predicates.

### 5. `taxa`

**Layout:** `taxa/taxa.parquet`

| Column      | Type     | Nullable | Meaning                                         | Example                                |
| ----------- | -------- | -------- | ----------------------------------------------- | -------------------------------------- |
| `ID`        | `int`    | No       | Ranked taxon dictionary lookup key from 1 to 25 | `1`                                    |
| `VERTEX_ID` | `string` | No       | Full taxon UUID, independent of rank            | `c23f8c50-1865-5d72-a00c-d36300d68e9c` |
| `NAME`      | `string` | No       | Scientific name                                 | `Homo sapiens`                         |
| `RANK`      | `string` | No       | Taxonomic rank                                  | `species`                              |

Exactly 25 rows, ordered by the gene-count ranking rule.

## Repository identities

Keep GitHub **`SkyeAv/Amalgam`** and Hugging Face **`SkyeAv/amalgam`** unchanged. Do not rename, move, duplicate, or create replacement repositories. Keep existing remotes and publisher defaults; only update graph contents and documentation for the revised schema.

## Complete output inventory

There are **31 parquet files**: 25 relation splits, 3 attribute splits, and 3 dictionary files. There is no nodes file and no `all` split.

## Final graph license

License the final AMALGAM graph under the unmodified **PolyForm Noncommercial 1.0.0** license, with no extra permissions, commercial-use exception, or alternative Amalgam license. The dataset card identifies PolyForm Noncommercial 1.0.0 and links directly to its full text. Do not describe the final graph as Apache-2.0 or as an unrestricted compilation.

Keep any legally required third-party attribution notices in a separate non-parquet `NOTICES.md`; they do not add permissions to the Amalgam license. No source or license columns are added to the graph tables. Verify the right to redistribute every input before release.

## Key and validation rules

- Every vertex identity is a full canonical UUIDv5; different kind/key pairs must never share an identity. No numeric range, truncation, or rank determines vertex identity.
- Every logical relation endpoint resolves to a vertex evidenced by a `has-category` relation. Exactly one object representation is populated: direct `OBJECT_ID` for ordinary relations, `CATEGORY_ID` with null `OBJECT_ID` for `has-category`, or `TAXON_ID` with null `OBJECT_ID` for `in-taxon` and `never-in-taxon`. Dictionary keys must resolve to the expected dictionary `VERTEX_ID`; all inapplicable object columns are null.
- Every attribute subject resolves to a vertex; attribute predicates have `KIND = attribute` and relation predicates have `KIND = relation`.
- Every vertex has exactly one `has-category` relation and exactly one `has-name` attribute.
- Every dictionary `VERTEX_ID` is present as a vertex. Integer dictionary `ID` values are lookup keys only; a graph traversal uses `VERTEX_ID`.
- Categories and predicates exactly match YAML IDs, names, kinds, and definitions.
- Every YAML parent declaration becomes a direct `subclass-of` relation with no dangling endpoints.
- Exactly 25 taxa exist; all taxon vertices, gene assignments, and `in-taxon` edges belong to that set.
- Every original predicate matches exactly one transform group; reversals are applied before export.
- Every admitted synonym and alternative identifier that survives scoped L1/L2 arbitration is represented by one `has-synonym` attribute; gate failures and arbitration losses are counted and audited.
- Every category/predicate has one `has-definition` attribute exactly matching YAML.
- No nodes, sources, licensing, provenance, or combined ontology parquet is emitted.

## Validation and publication gates

- [ ] Pin Prettier 3.6.2 with its lockfile and yamllint 1.38.0 in the uv command; add YAML/Markdown write, formatting-check, and strict-yamllint commands, and integrate them into `make fix`, `make lint`, and `make check`.
- [ ] Verify formatting is idempotent, yamllint passes with zero warnings, every authored YAML file and embedded plan schema is covered, comments and parsed values are preserved, and test/production manifest copies remain identical. Vendored upstream model YAML stays byte-identical to its pinned checksum and is explicitly excluded from formatting.
- [ ] Validate all four YAML documents strictly, including unknown fields, duplicate IDs/names, invalid parents, incomplete predicate mappings, text-processing rules, and reversal conflicts.
- [ ] Verify the five table-family schemas with Spark and Arrow readers.
- [ ] Verify all 31 parquet files and kebab-case filenames; verify HF split names use valid underscore equivalents.
- [ ] Verify 19 categories, 28 predicates, and 25 taxa with exact YAML definitions.
- [ ] Query category definitions in TigerGraph and reconstruct an `AMALGAM:<ID>` CURIE without reading parquet dictionaries externally.
- [ ] Verify every vertex has one category and one name, every relation/attribute references the correct predicate kind, object-column nullability follows the predicate split, and the TigerGraph loader resolves category/taxon integer keys to the correct full UUID object endpoints.
- [x] Verify the first 25 Tablassert-derived taxa in declared order, gene filtering, taxon filtering, and removal of all incident dangling edges.
- [ ] Verify every original predicate transform and every reversed endpoint pair against small fixtures.
- [ ] Restore historical Porter2, lowercase, quote-cleaning, L1/L2, admission-gate, and scoped-arbitration regression tests; verify original VALUE strings remain unchanged.
- [ ] Check in and run byte-for-byte golden tests against Tablassert commit `1285c690b6a88b42820535472ac1364010a99988` / `rust-stemmers` 1.2.0, including `pancreatic cancer -> cancer pancreat -> cancerpancreat`, Unicode lowercase, Unicode whitespace, quote fixpoints, digit/punctuation pass-through, sorted/deduplicated tokens, and conditional-L2 gates.
- [ ] Verify admitted surviving synonyms appear once per vertex; verify arbitration losses, gate drops, and preferred-name fallback counts in audit output.
- [ ] Verify no normalization or synonym collision merges vertices and no category/taxon scope leaks occur.
- [ ] Pin `java-uuid-generator` 5.2.0 and verify UUIDv5 reference vectors against Python's independent `uuid.uuid5` implementation, namespace pinning, canonical-key uniqueness, lowercase hyphenated encoding, version `5`, RFC variant bits, cross-kind separation, and collision detection. Verify rebuilding or reranking taxa never changes existing UUIDs.
- [ ] Verify all three vendored Biolink 4.4.6 copies have the pinned SHA-256 and the internal manifest reports `model_version = 4.4.6`.
- [ ] Run a small TigerGraph loading rehearsal using global vertex IDs, relation edges, literal attributes, and dictionary tables.
- [ ] Measure compressed bytes and file counts against the previous release.
- [ ] Verify publication targets remain the existing GitHub `SkyeAv/Amalgam` and Hugging Face `SkyeAv/amalgam` repositories, with no rename or move operation.
- [ ] Verify the final graph's unmodified PolyForm Noncommercial 1.0.0 license and matching HF metadata, with no additional Amalgam permissions.
- [ ] Publish YAML files, ID mappings, PolyForm license text, required separate notices, and run manifest; replace data only in one atomic commit after remote loading checks pass.

## Audit conclusions to record before publication

- Whether the 25 condensed relation predicates and 3 attribute predicates preserve enough semantic detail for downstream users.
- Whether literal-valued attribute edges are the desired TigerGraph representation, or whether names/synonyms should become vertex properties during loading.
- Resolved: raw gene-count ranking produced plant- and amphibian-heavy outliers. The published graph now uses the first 25 taxa in the Tablassert-derived `config/taxa.yaml` order, with independent dictionary UUID and scientific-name checks.
- Whether canonical full UUID strings and dictionary-backed vertices satisfy TigerGraph `STRING` primary-ID loading and query requirements.
- Whether removing the nodes file and all source/license columns remains acceptable.

## Full UUID capacity and trillion-scale identifiers

Eight decimal digits provide at most 100 million values and cannot support trillions of identifiers. This revision removes the eight-digit restriction and numeric vertex allocation entirely.

UUIDv5 preserves the complete 128-bit UUID representation, with **122 variable bits** after version and variant bits. Its effective output space is approximately **5.3 × 10^36** values. Under the uniform-hash approximation, one trillion distinct kind/key pairs has an accidental collision probability of approximately **9.4 × 10^-14**. This is not a mathematical uniqueness guarantee, so the build still detects distinct keys with equal UUIDs and fails.

The chosen namespace gives deterministic IDs: the same namespace and canonical kind/key always yield the same UUID. No persistent counter, per-category capacity, random retry loop, or eight-digit suffix is needed. UUIDv5 is an identity mechanism, not a security token; it uses SHA-1 and is not designed to resist adversarial collision attacks.

Store the full canonical 36-character UUID string for TigerGraph interoperability. Its uncompressed representation is larger than an eight-byte integer, and random-looking UUIDs compress less well than sequential counters. Measure that storage cost rather than claiming the UUID change saves space. No bits are discarded to reduce file size.

## Completed schema-6 validation and publication (2026-11-10)

- Source commit: `08f7cb07d296cd1ebb4a89275382b2d3d0b254c9`.
- Quality gate: wenceslaus `make check` passed scalafix, scalafmt, YAML lint, 14 Python publisher tests, and the full Scala suite. Independent code review passed the taxon-selection and publisher contracts.
- Fresh execution: `graphRun --profile wenceslaus` completed on `local[64]` after a separate cluster attempt failed from an executor heartbeat timeout. The retry used no remote executors and produced no mixed-source fallback.
- Artifact: 30,851,469 vertices; 47,406,754 relations; 70,733,083 attributes; 19 categories; 28 predicates; 25 taxa. The 31 parquet files total 4,798,406,081 bytes.
- Taxa: IDs 1-5 are Homo sapiens, Mus musculus, Bos taurus, Saccharomyces cerevisiae S288C, and Arabidopsis thaliana; ID 25 is Escherichia phage T1. All UUIDv5 values and scientific names were independently recomputed.
- Independent artifact audit: 31 parquet files and 47 staged files passed schema, inventory, manifest, source/model pin, taxon nullability, dictionary, and licensing checks. Approval hash: `43950591adf5bd032c57229437618132b0cac07b8a7fe14450a1a4aa37ea05c0`.
- Publication: Hugging Face `SkyeAv/amalgam` revision `284dc7ec0cefbecc5cce02b96b29cc5957a3fa4f`.
- Post-publication verification: remote `taxa/taxa.parquet` SHA-256 `0f48a23aa11091d9a6829f186088415c75ab163ce344148fa8f7c7e9fc091059`, `README.md` SHA-256 `530daee4a625eb7f00805a62d5ba6075b0049da180e7994516747eb47601c695`, and `taxa.yaml` SHA-256 `4335715b238469bd08324b18db9b8419b11f076bd28dbae62265dccdaeed68f7` exactly match the validated staging files. The first verification request encountered propagation 404; a read-only retry succeeded without another upload.

## Completed additive compact encoding (2026-11-10)

- Encoding: global one-based int32 references in `(KIND, KEY)` order, one shared binary16 UUID dictionary, and Zstandard level 9. Integer IDs are dictionary keys, not vertex identities. All 31 schema-6 tables plus typed vertex and conflict audits produce 33 compact parquet files under `compact/`.
- Complete baseline accounting: 4,798,406,081 parquet bytes + 3,140,955,430 `vertex-ids.tsv` bytes + 23,343,938 `conflicts.tsv` bytes = 7,962,705,449 bytes. Compact payload: 4,235,688,222 bytes. Savings: 3,727,017,227 bytes (46.805916%).
- Preserved logical counts: 30,851,469 vertices, 47,406,754 relations, 70,733,083 attributes, 19 categories, 28 predicates, 25 taxa, and 182,674 conflicts. Full conversion compared every row, literal, UUID reference, null mask, dictionary key, and table order against schema-6.
- Parser and semantic repairs: Spark 4.0.1 unquoted backslashes remain literal, quoted backslashes and quotes roundtrip, and quoted LF is supported. Vertex audit names match `has-name`; dictionary display names are independent literals and need not match vertex audit names. Two failed local candidates remain marked `lossless: false` and were never uploaded.
- Verification: 34/34 combined publisher/converter tests and 24/24 independent-validator tests passed locally and remotely; focused code reviews approved; fresh remote `make check` passed. The independent full artifact audit approved manifest SHA-256 `213d5340024d3f69f9d9b17622447d4158e916fef6d77707d48043cf69c2ac69`.
- Publication: HF `SkyeAv/amalgam` revision `0558531533c1928daab4983e368e914f7bd4b86d`, one parent-pinned additive commit with no deletes. All 47 schema-6 staged paths remain present alongside all 35 compact staged paths.
- Post-publication verification: HF LFS SHA-256 matches all 33 compact and all 31 schema-6 parquet files, with every compact staged size matched. HF `datasets 5.2.0` exposes `Value('fixed_size_binary[16]')`; streamed vertex bytes and decoded UUID match staging, and all 19 materialized compact category rows match exactly.

## Canonical compact-only migration (2026-11-10)

- User superseded additive coexistence: noncompact HF artifacts and publisher code are removed, and `compact_` prefixes are forbidden. Schema-6 remains only a local conversion and provenance intermediate.
- Canonical HF configs are exactly `relations`, `attributes`, `categories`, `predicates`, `taxa`, `vertices`, and `conflicts`. The 33 compact parquet files now occupy normal paths; `compact/` and both TSV audits are absent.
- Removed `publish_graph_hf.py`, `publish_hf.py`, `publish-hf.sh`, and artifact-specific tests. Shared `graph_provenance_hf.py` retains source/model/legal/taxon and local parquet checks; canonical staging verifies all 13 metadata files byte-for-byte.
- Fresh full-row staging passed with 48 files. The reviewed read-only plan required parent `0558531533c1928daab4983e368e914f7bd4b86d`, 48 additions, 36 deletions, and a 50-file final tree. Two code reviews approved; 31 offline tests and full remote `make check` passed.
- Canonical HF revision `472e32d3399758f2e50e1cb9350524aa3a9b4f4a` completed in one atomic commit. Verification found exactly 50 files, all 33 parquet LFS SHA-256 values matched, every staged size matched, and no noncanonical artifacts remained.
- HF `datasets 5.2.0` loaded normal `vertices`, `relations`, `categories`, and `conflicts` configs. The default config is `relations`; binary16 UUID decoding, streamed rows, and all 19 materialized categories match staging.
