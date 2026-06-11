# Databricks Document Processing

A medallion (Bronze → Silver → Gold) knowledge pipeline that ingests PDFs and engineering drawings, parses them with Databricks `ai_parse_document()`, and surfaces rich, queryable metadata for search, RAG, and knowledge retrieval.

## Contents

| File | Description |
| --- | --- |
| `document_parsing_pipeline.sql` | Production pipeline as a [Lakeflow Spark Declarative Pipeline (SDP)](https://docs.databricks.com/aws/en/dlt/). Incrementally ingests from S3 via Auto Loader using `CREATE OR REFRESH STREAMING TABLE` / `MATERIALIZED VIEW`. |
| `document_parsing_interactive.py` | The same logic as a Databricks notebook using standard `CREATE OR REPLACE TABLE` statements you can run interactively on any SQL Warehouse or cluster. Best for ad-hoc exploration and quick validation. |

## Pipeline Layers

| Layer | Purpose |
| --- | --- |
| **Bronze** | Raw binary files ingested from the source path. Full file metadata preserved. |
| **Silver** | Parsed document structure via `ai_parse_document()`, with metadata exploded into queryable columns (page counts, element types, titles, has_tables/has_figures, full text). |
| **Gold** | Flattened, one-row-per-element table (text, tables, figures, headers) with section context — ready for search, chunking, or RAG. |

## Which file should I use?

| | Interactive (`.py`) | SDP Pipeline (`.sql`) |
| --- | --- | --- |
| Incremental processing | No (full reprocess each run) | Yes (only new files) |
| Scheduling & monitoring | Manual / notebook job | Built-in |
| Error handling | Manual | Automatic retries |
| Speed to first result | Faster (no pipeline deploy) | Slower initial setup |
| Best for | Demo / exploration | Production |

## Getting Started

### Interactive notebook
1. Import `document_parsing_interactive.py` into your Databricks workspace.
2. Set `catalog`, `schema`, and `source_path` in the configuration cell.
3. Run the cells top to bottom.

### SDP pipeline
1. Create a Lakeflow Spark Declarative Pipeline using `document_parsing_pipeline.sql`.
2. Replace the `<YOUR_CATALOG>`, `<YOUR_SCHEMA>`, and `<YOUR_S3_PATH>` placeholders.
3. Deploy and run the pipeline.

## Requirements

- A Databricks workspace with Unity Catalog enabled.
- Access to the `ai_parse_document()` AI function (and `ai_mask()` for the optional PII redaction step).
- A SQL Warehouse or cluster (interactive) / pipeline compute (SDP).

## Roadmap

- **PII redaction** — an optional redacted gold layer using `ai_mask()` to mask names, emails, phone numbers, and addresses before exposing data to downstream consumers (see notes in `document_parsing_pipeline.sql`).
