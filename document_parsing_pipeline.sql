-- Databricks notebook source
-- DBTITLE 1,Pipeline Overview
-- MAGIC %md
-- MAGIC # Enterprise Knowledge Pipeline
-- MAGIC
-- MAGIC Ingests PDFs and engineering drawings from S3 via Auto Loader, parses them with `ai_parse_document()`, and surfaces maximum metadata for downstream knowledge retrieval.
-- MAGIC
-- MAGIC ### Pipeline Layers
-- MAGIC
-- MAGIC | Layer | Purpose |
-- MAGIC | --- | --- |
-- MAGIC | **Bronze** | Raw binary files ingested incrementally from S3 via Auto Loader. Full file metadata preserved. |
-- MAGIC | **Silver** | Parsed document structure via `ai_parse_document()`. Rich metadata exploded into queryable columns. |
-- MAGIC | **Gold** | Flattened elements (text, tables, figures, headers) ready for search, chunking, or RAG. |
-- MAGIC
-- MAGIC ### Future: PII Redaction
-- MAGIC A planned enhancement will apply `ai_mask()` to redact names, email addresses, and other PII before the gold layer is exposed to downstream consumers.
-- MAGIC
-- MAGIC ---
-- MAGIC
-- MAGIC > **Deploy as:** Lakeflow Spark Declarative Pipeline (SDP) — `CREATE OR REFRESH` syntax below only runs inside a pipeline context.

-- COMMAND ----------

-- DBTITLE 1,Pipeline Configuration
-- ============================================================
-- CONFIGURATION
-- Update these before deploying the pipeline
-- ============================================================
-- <YOUR_CATALOG>       e.g. 'main'
-- <YOUR_SCHEMA>        e.g. 'knowledge_base'
-- <YOUR_S3_PATH>       e.g. 's3://my-bucket/engineering-docs/'
-- <YOUR_IMAGE_VOLUME>  e.g. '/Volumes/main/knowledge_base/page_images/' (optional, for figure debugging)

-- COMMAND ----------

-- DBTITLE 1,Bronze: Ingest Raw Documents from S3
-- ============================================================
-- BRONZE: Incrementally ingest documents from S3 via Auto Loader
-- ============================================================
-- Preserves all available file-level metadata so downstream layers
-- can filter, partition, or audit by file properties.
--
-- Column Guide:
--   path                  : Full S3 URI of the source file
--   content               : Raw binary bytes of the document
--   file_name             : Just the filename (e.g. 'drawing_v3.pdf')
--   file_size_bytes       : Size in bytes — useful for flagging large/corrupt files
--   file_modified_at      : Last-modified timestamp from S3
--   file_path             : Full path from _metadata (same as path, kept for lineage)
--   _ingested_at          : When this row was written to bronze
-- ============================================================

CREATE OR REFRESH STREAMING TABLE <YOUR_CATALOG>.<YOUR_SCHEMA>.bronze_raw_documents (
  CONSTRAINT valid_content EXPECT (content IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Raw binary documents ingested incrementally from S3. Source of truth for all downstream parsing.'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT
  path,
  content,
  regexp_extract(path, '[^/]+$', 0) AS file_name,
  length(content) AS file_size_bytes,
  _metadata.file_modification_time AS file_modified_at,
  _metadata.file_path AS file_path,
  current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '<YOUR_S3_PATH>',
  format => 'binaryFile'
);

-- COMMAND ----------

-- DBTITLE 1,Silver: Parse Documents with ai_parse_document
-- ============================================================
-- SILVER: Parse documents and extract structured content + metadata
-- ============================================================
-- Runs ai_parse_document with figure descriptions enabled so
-- engineering drawings get AI-generated descriptions.
--
-- Column Guide:
--   path                   : Source file path (join key to bronze)
--   file_name              : Filename for easy filtering
--   file_size_bytes        : Original file size
--   file_modified_at       : S3 last-modified time
--   _ingested_at           : When bronze ingested this file
--   _parsed_at             : When this silver row was computed
--   parse_success          : TRUE if parsing succeeded, FALSE if error
--   parse_error            : Error message if parsing failed, NULL otherwise
--   num_pages              : Total page count in the document
--   num_elements           : Total structural elements extracted
--   document_title         : First 'title' element found (if any)
--   has_tables             : Whether the doc contains table elements
--   has_figures            : Whether the doc contains figure elements
--   element_type_summary   : Map of element_type -> count (e.g. {text: 45, table: 3})
--   parsed_doc             : Full VARIANT output — use for downstream ai_extract/ai_classify
--   pages_metadata         : Array of page-level metadata (dimensions, page numbers)
--   full_text              : Concatenated plain text of all elements (for full-text search)
-- ============================================================

CREATE OR REFRESH MATERIALIZED VIEW <YOUR_CATALOG>.<YOUR_SCHEMA>.silver_parsed_documents
COMMENT 'Parsed document metadata and content. Each row = one source document with full structural extraction.'
TBLPROPERTIES ('quality' = 'silver')
AS
WITH parsed AS (
  SELECT
    path,
    file_name,
    file_size_bytes,
    file_modified_at,
    _ingested_at,
    current_timestamp() AS _parsed_at,
    ai_parse_document(
      content,
      MAP(
        'version', '2.0',
        'descriptionElementTypes', '*'
      )
    ) AS parsed_doc
  FROM <YOUR_CATALOG>.<YOUR_SCHEMA>.bronze_raw_documents
)
SELECT
  path,
  file_name,
  file_size_bytes,
  file_modified_at,
  _ingested_at,
  _parsed_at,

  -- Parse status
  try_cast(parsed_doc:error_status AS STRING) IS NULL AS parse_success,
  try_cast(parsed_doc:error_status AS STRING) AS parse_error,

  -- Document-level stats
  size(try_cast(parsed_doc:document:pages AS ARRAY<VARIANT>)) AS num_pages,
  size(try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>)) AS num_elements,

  -- Quick-access metadata
  (
    SELECT try_cast(e.content AS STRING)
    FROM (SELECT explode(try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>)) AS e) t
    WHERE try_cast(t.e:type AS STRING) = 'title'
    LIMIT 1
  ) AS document_title,

  exists(
    try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>),
    e -> try_cast(e:type AS STRING) = 'table'
  ) AS has_tables,

  exists(
    try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>),
    e -> try_cast(e:type AS STRING) = 'figure'
  ) AS has_figures,

  -- Element type distribution for profiling
  map_from_entries(
    transform(
      array_distinct(
        transform(
          try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>),
          e -> try_cast(e:type AS STRING)
        )
      ),
      t -> struct(
        t,
        size(filter(
          try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>),
          e -> try_cast(e:type AS STRING) = t
        ))
      )
    )
  ) AS element_type_summary,

  -- Full parsed output for downstream AI functions
  parsed_doc,

  -- Page metadata (dimensions, IDs)
  parsed_doc:document:pages AS pages_metadata,

  -- Full text for search/indexing
  concat_ws('\n\n',
    transform(
      try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>),
      element -> try_cast(element:content AS STRING)
    )
  ) AS full_text

FROM parsed
WHERE try_cast(parsed_doc:error_status AS STRING) IS NULL;

-- COMMAND ----------

-- DBTITLE 1,Gold: Exploded Elements for Knowledge Retrieval
-- ============================================================
-- GOLD: Flattened element-level table for knowledge retrieval
-- ============================================================
-- Each row = one structural element (paragraph, table, figure, etc.)
-- from a source document. Designed for:
--   - Full-text search / vector search
--   - Filtering by element type (e.g. only tables, only figures)
--   - Joining back to document-level metadata
--
-- Column Guide:
--   element_id             : Deterministic ID (file + position) for dedup/primary key
--   path                   : Source file path
--   file_name              : Source filename
--   document_title         : Title of the source document (if detected)
--   element_position       : 0-based position of this element in the document
--   element_type           : Type: text, table, figure, title, section_header,
--                            caption, page_header, page_footer, page_number, footnote
--   element_content        : The actual content (text, HTML for tables, description for figures)
--   content_length         : Character length of the element content
--   page_number            : Which page this element appears on (if available)
--   section_context        : Most recent section_header before this element
--   file_modified_at       : When the source file was last modified in S3
--   _parsed_at             : When parsing was performed
-- ============================================================

CREATE OR REFRESH MATERIALIZED VIEW <YOUR_CATALOG>.<YOUR_SCHEMA>.gold_document_elements (
  CONSTRAINT valid_content EXPECT (element_content IS NOT NULL AND length(element_content) > 0)
    ON VIOLATION DROP ROW
)
COMMENT 'One row per document element (paragraph, table, figure, header). Optimized for knowledge retrieval and search indexing.'
TBLPROPERTIES (
  'quality' = 'gold',
  'delta.enableChangeDataFeed' = 'true'
)
AS
SELECT
  -- Deterministic primary key
  md5(concat(path, '::', cast(element.pos AS STRING))) AS element_id,

  -- Source document identifiers
  path,
  file_name,
  document_title,

  -- Element details
  element.pos AS element_position,
  try_cast(element.val:type AS STRING) AS element_type,
  try_cast(element.val:content AS STRING) AS element_content,
  length(try_cast(element.val:content AS STRING)) AS content_length,

  -- Page reference (from element metadata if available)
  try_cast(element.val:page AS INT) AS page_number,

  -- Section context: last section_header before this element
  (
    SELECT try_cast(prev.val:content AS STRING)
    FROM posexplode(try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>)) AS prev
    WHERE prev.pos < element.pos
      AND try_cast(prev.val:type AS STRING) = 'section_header'
    ORDER BY prev.pos DESC
    LIMIT 1
  ) AS section_context,

  -- Timestamps for lineage
  file_modified_at,
  _parsed_at

FROM <YOUR_CATALOG>.<YOUR_SCHEMA>.silver_parsed_documents,
  LATERAL posexplode(try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>)) AS element(pos, val);

-- COMMAND ----------

-- DBTITLE 1,Future: PII Redaction with ai_mask
-- MAGIC %md
-- MAGIC ---
-- MAGIC ## Future Enhancement: PII Redaction with `ai_mask()`
-- MAGIC
-- MAGIC Before exposing the gold layer to end users, apply `ai_mask()` to redact sensitive information.
-- MAGIC
-- MAGIC ### Approach
-- MAGIC
-- MAGIC Add a **redacted gold layer** between silver and the final consumer-facing table:
-- MAGIC
-- MAGIC ```sql
-- MAGIC CREATE OR REFRESH MATERIALIZED VIEW <catalog>.<schema>.gold_elements_redacted
-- MAGIC AS
-- MAGIC SELECT
-- MAGIC   element_id,
-- MAGIC   path,
-- MAGIC   file_name,
-- MAGIC   document_title,
-- MAGIC   element_position,
-- MAGIC   element_type,
-- MAGIC   -- Redact PII from the content
-- MAGIC   ai_mask(
-- MAGIC     element_content,
-- MAGIC     ARRAY('person_name', 'email', 'phone_number', 'address')
-- MAGIC   ) AS element_content_redacted,
-- MAGIC   element_content AS element_content_raw,  -- Keep raw for authorized users
-- MAGIC   content_length,
-- MAGIC   page_number,
-- MAGIC   section_context,
-- MAGIC   file_modified_at,
-- MAGIC   _parsed_at
-- MAGIC FROM <catalog>.<schema>.gold_document_elements;
-- MAGIC ```
-- MAGIC
-- MAGIC ### What `ai_mask()` handles
-- MAGIC
-- MAGIC | Entity Type | Example Before | Example After |
-- MAGIC | --- | --- | --- |
-- MAGIC | `person_name` | "John Smith approved the drawing" | "[PERSON] approved the drawing" |
-- MAGIC | `email` | "Contact john.smith@acme.com" | "Contact [EMAIL]" |
-- MAGIC | `phone_number` | "Call +1-555-123-4567" | "Call [PHONE]" |
-- MAGIC | `address` | "Ship to 123 Main St, Houston TX" | "Ship to [ADDRESS]" |
-- MAGIC
-- MAGIC ### Access Control Pattern
-- MAGIC - **General users**: Query `gold_elements_redacted` (PII masked)
-- MAGIC - **Authorized users**: Query `gold_document_elements` directly (raw text, requires elevated permissions via UC row/column policies)

-- COMMAND ----------

-- DBTITLE 1,Querying Guide
-- MAGIC %md
-- MAGIC ---
-- MAGIC ## Querying Guide
-- MAGIC
-- MAGIC Once deployed, here are common queries for the knowledge repository:
-- MAGIC
-- MAGIC ### Find all engineering drawings containing tables
-- MAGIC ```sql
-- MAGIC SELECT file_name, document_title, num_pages, element_type_summary
-- MAGIC FROM <catalog>.<schema>.silver_parsed_documents
-- MAGIC WHERE has_tables = TRUE;
-- MAGIC ```
-- MAGIC
-- MAGIC ### Search for content mentioning a topic
-- MAGIC ```sql
-- MAGIC SELECT file_name, document_title, section_context, element_content
-- MAGIC FROM <catalog>.<schema>.gold_document_elements
-- MAGIC WHERE element_type IN ('text', 'section_header')
-- MAGIC   AND LOWER(element_content) LIKE '%pressure valve%';
-- MAGIC ```
-- MAGIC
-- MAGIC ### Get all figures with their AI-generated descriptions
-- MAGIC ```sql
-- MAGIC SELECT file_name, document_title, page_number, element_content AS figure_description
-- MAGIC FROM <catalog>.<schema>.gold_document_elements
-- MAGIC WHERE element_type = 'figure';
-- MAGIC ```
-- MAGIC
-- MAGIC ### Document inventory with parsing stats
-- MAGIC ```sql
-- MAGIC SELECT file_name, num_pages, num_elements, element_type_summary, file_modified_at
-- MAGIC FROM <catalog>.<schema>.silver_parsed_documents
-- MAGIC ORDER BY file_modified_at DESC;
-- MAGIC ```