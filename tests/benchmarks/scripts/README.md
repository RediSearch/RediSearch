# MS MARCO Benchmark Dataset Generator

Generate MS MARCO document datasets for RediSearch benchmarks with 64 tags.

**Jira**: [MOD-13349](https://redislabs.atlassian.net/browse/MOD-13349)
**PR**: [#8004](https://github.com/RediSearch/RediSearch/pull/8004)

---

## Current Status

### Dataset Generation
| Step | Status |
|------|--------|
| Download `msmarco_v2_doc.tar` | ✅ Complete (34.6 GB) |
| Extract shards | ✅ Complete (60 shards) |
| Generate 6M dataset with 64 tags | ✅ Complete (5,978,761 docs, 55 GB) |
| Upload to S3 | ✅ Complete |
| Create benchmark YAMLs | ✅ Complete (6 files) |

### CI Integration
| Step | Status | Notes |
|------|--------|-------|
| Create dedicated labels | ✅ Complete | `action:run-msmarco-benchmark`, `action:run-msmarco-benchmark-fast` |
| Configure workflow triggers | ✅ Complete | Added to `benchmark-trigger.yml`, `benchmark-runner.yml` |
| Fast benchmark (500K docs) | 🔄 In Progress | Using `oss-cluster-08-primaries` (90GB) |
| Full benchmark (6M docs) | ⏳ Pending | Needs custom 250GB setup in redisbench-admin |

### Known Issues
1. **Custom 250GB cluster not supported**: The `oss-cluster-08-primaries-250gb` setup requires changes to the `redisbench-admin` Terraform modules. For now, fast benchmarks use the existing `oss-cluster-08-primaries` (90GB).

2. **YAML structure**: Benchmark YAMLs must follow the correct pattern:
   - **Load-only benchmarks**: `ftsb_redisearch` goes in `clientconfig`
   - **Query benchmarks**: `ftsb_redisearch` goes in `dbconfig` (for pre-loading) AND `clientconfig` (for querying)

---

## Quick Start

```bash
# 1. Extract shards (if not done)
mkdir -p extracted && tar -xf msmarco_v2_doc.tar -C extracted

# 2. Generate dataset (50% sample → 5,978,761 docs). --doc-limit is required:
#    the default of 5,000,000 stops short of the full sample.
python3 generate_msmarco_dataset.py \
  --shards-dir ./extracted/msmarco_v2_doc \
  --sample-pct 50 \
  --doc-limit 6000000 \
  --dataset-name 6M-msmarco-documents \
  --output-dir ./output

# Or skip the download and extraction: stream the tar (`--tar-path -`), so
# only the output needs disk space (~60 GB per format)
curl -s https://msmarco.z22.web.core.windows.net/msmarcoranking/msmarco_v2_doc.tar \
  | python3 generate_msmarco_dataset.py \
      --tar-path - \
      --sample-pct 50 \
      --doc-limit 6000000 \
      --dataset-name 6M-msmarco-documents \
      --output-dir ./output

# 3. Upload to S3
aws s3 cp ./output/ s3://benchmarks.redislabs/redisearch/datasets/6M-msmarco-documents/ --recursive
```

---

## Dataset Details

| Property | Value |
|----------|-------|
| **Source** | MS MARCO Document v2 |
| **Total docs** | 5,978,761 (50% sample of 12M) |
| **SETUP.csv size** | ~55 GB |
| **Tags** | 64 tags with varying cardinality |

### Tag Distribution

| Tier | Tags | Probability | Avg docs/tag |
|------|------|-------------|--------------|
| HIGH | t00-t07 (8 tags) | 45% each | ~2.7M |
| MEDIUM | t08-t23 (16 tags) | 15% each | ~900K |
| LOW | t24-t63 (40 tags) | 3% each | ~180K |

Average: **~7 tags per document**

---

## RediSearch Schema

```
FT.CREATE ms_marco_idx ON HASH PREFIX 1 doc: SCHEMA
  url TEXT
  title TEXT WEIGHT 2.0
  headings TEXT WEIGHT 1.5
  body TEXT
  tags TAG SEPARATOR ","
  n_uniform NUMERIC
  n_uniform_small NUMERIC
  n_cat NUMERIC
  doc_len NUMERIC
  g_uniform GEO
  g_cluster GEO
```

> **Note**: the NUMERIC fields exist only in datasets regenerated with the
> current generator (deterministic per-doc values; see
> `generate_numeric_fields_for_doc`). Declaring them against an older dataset
> is harmless — the fields are simply absent from the documents — but the
> `QUERY_numeric.csv` workload (and the numeric queries inside
> `QUERY_all.csv`) is only meaningful against a regenerated dataset.

> **Note**: the same holds for the GEO fields (`generate_geo_fields_for_doc`)
> and the `QUERY_geo*.csv` workloads. Each run also writes
> `<dataset-name>.query_match_counts.md`: every GEO query's match count over
> all docs and over one benchmark load, checked against its group's size band.

> **Note**: datasets written by earlier versions of the generator index
> different text in two ways. HASH datasets store `\"` and `\\` wherever the
> source text has `"` and `\`; RediSearch reads a backslash in a TEXT value as
> an escape, so they index terms such as `"the` and a standalone `"` that the
> JSON datasets do not. Both formats drop a lone carriage return without a
> space, joining the words around it. Regenerating a dataset removes both.

### Missing fields (`--missing-fields`)

`--missing-fields` adds three TAG fields for `INDEXMISSING` benchmarks, and
names the dataset `…-msmarco-missing-documents`. Each document gets each field
(value `y`) independently, by a hash of the document ID:

| Field | Present in | `ismissing()` matches |
|-------|------------|-----------------------|
| `m01` | 99% | ~1% |
| `m50` | 50% | ~50% |
| `m99` | 1% | ~99% |

Declare them as `m01 TAG INDEXMISSING m50 TAG INDEXMISSING m99 TAG INDEXMISSING`.
The flag also writes `QUERY_missing-{low,mid,high}.csv`, one `ismissing()`
query each. Each row ends in `DIALECT 2`, because only the v2 parser knows
`ismissing()`. These queries are not part of `QUERY_all.csv`.

> **Note**: Benchmark queries use `NOCONTENT` flag to avoid loading field values from keyspace,
> enabling fair comparison with disk-based implementations (RoR vs RoF) that don't use a loader.

---

## Benchmark Files

Located in `tests/benchmarks/`:

| File | Description | Docs |
|------|-------------|------|
| `search-msmarco-6M-documents-load.yml` | Data ingestion benchmark | 6M |
| `search-msmarco-6M-documents-load-fast.yml` | Fast load smoke test | 500K |
| `search-msmarco-6M-documents-baseline-query.yml` | Single-word queries | 6M |
| `search-msmarco-6M-documents-baseline-query-fast.yml` | Fast query smoke test | 500K |
| `search-msmarco-6M-documents-and-query.yml` | Multi-term AND queries | 6M |
| `search-msmarco-6M-documents-phrase-query.yml` | Phrase queries | 6M |

---

## Local Testing

Test the benchmark data loading locally before running in CI:

```bash
# 1. Build RediSearch
make build

# 2. Start Redis cluster (8 primaries)
redis-server --loadmodule bin/linux-x64-release/search-community/redisearch.so --port 6379 &

# 3. Create the index
redis-cli FT.CREATE ms_marco_idx ON HASH PREFIX 1 doc: SCHEMA \
  url TEXT title TEXT WEIGHT 2.0 headings TEXT WEIGHT 1.5 body TEXT tags TAG SEPARATOR "," \
  n_uniform NUMERIC n_uniform_small NUMERIC n_cat NUMERIC doc_len NUMERIC \
  g_uniform GEO g_cluster GEO

# 4. Download and test with a small sample (first 1000 lines)
curl -s "https://s3.amazonaws.com/benchmarks.redislabs/redisearch/datasets/6M-msmarco-documents/6M-msmarco-documents.redisearch.commands.SETUP.csv" | head -1000 > sample.csv

# 5. Load using ftsb_redisearch (install from https://github.com/RediSearch/ftsb)
ftsb_redisearch -input sample.csv -workers 4

# 6. Verify
redis-cli FT.INFO ms_marco_idx | grep num_docs
```

### Using Docker

```bash
# Start Redis with RediSearch module
docker run -d --name redis-search -p 6379:6379 redis/redis-stack-server:latest

# Create index and test
redis-cli -p 6379 FT.CREATE ms_marco_idx ON HASH PREFIX 1 doc: SCHEMA \
  url TEXT title TEXT WEIGHT 2.0 headings TEXT WEIGHT 1.5 body TEXT tags TAG SEPARATOR "," \
  n_uniform NUMERIC n_uniform_small NUMERIC n_cat NUMERIC doc_len NUMERIC \
  g_uniform GEO g_cluster GEO
```

---

## CI Trigger Labels

| Label | Description |
|-------|-------------|
| `action:run-msmarco-benchmark` | Run full 6M document benchmark (~1 hour) |
| `action:run-msmarco-benchmark-fast` | Run fast 500K document smoke test (~15 min) |

---

# Dropindex KEEPDOCS Writer Contention Dataset

Generate the dataset used by
`tests/benchmarks/search-dropindex-keepdocs-gil-writer-contention.yml`.

The default dataset creates 10K HASH indexes, loads 500 documents per index
(5M HASH keys), then generates a deterministic benchmark stream where every
`FT._DROPINDEXIFX ... _FORCEKEEPDOCS` is immediately followed by 100 short
foreground `INCR` writes. The deterministic stream keeps those writes adjacent
to background cleanup and avoids measuring a writer-only tail after all indexes
are dropped.

```bash
python3 generate_dropindex_writer_contention_dataset.py \
  --output-dir ./output/dropindex-keepdocs-gil-10K-indexes-500-docs

./upload_to_s3.sh \
  dropindex-keepdocs-gil-10K-indexes-500-docs \
  ./output/dropindex-keepdocs-gil-10K-indexes-500-docs
```

The regular benchmark runner expects the SETUP and BENCH files to be available
at the public S3 URLs referenced by the benchmark YAML.

Run only this benchmark on `oss-standalone` with:

```bash
gh workflow run benchmark-runner.yml \
  --repo RediSearch/RediSearch \
  --ref master \
  -f extended=false \
  -f allowed_setup=oss-standalone \
  -f benchmark_filter=search-dropindex-keepdocs-gil-writer-contention.yml
```

For local smoke testing, scale the workload down:

```bash
python3 generate_dropindex_writer_contention_dataset.py \
  --dataset-name dropindex-keepdocs-gil-smoke \
  --index-count 10 \
  --docs-per-index 50 \
  --writes-per-drop 10 \
  --output-dir ./output/dropindex-keepdocs-gil-smoke
```

---

## References

- [ir-datasets: msmarco-document-v2](https://ir-datasets.com/msmarco-document-v2.html)
- [ftsb - Full-Text Search Benchmark](https://github.com/RediSearch/ftsb)
- Confluence: "Performance Search - Load & Index measurements"
