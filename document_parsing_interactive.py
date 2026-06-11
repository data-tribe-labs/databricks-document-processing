# Databricks notebook source
# DBTITLE 1,Interactive SQL Approach
# MAGIC %md
# MAGIC # Enterprise Knowledge Pipeline — Interactive SQL
# MAGIC
# MAGIC This notebook achieves the **same outcome** as the SDP pipeline in [`databricks_unstructured_data_processing`](./databricks_unstructured_data_processing), but using standard `CREATE OR REPLACE TABLE` statements your team can run interactively on any SQL Warehouse or cluster.
# MAGIC
# MAGIC **When to use this:**
# MAGIC - Ad-hoc exploration of a new document set
# MAGIC - Quick validation before committing to a full pipeline
# MAGIC - Teams who prefer running cells one-by-one in a notebook
# MAGIC
# MAGIC **Trade-offs vs SDP:**
# MAGIC
# MAGIC | | Interactive SQL | SDP Pipeline |
# MAGIC | --- | --- | --- |
# MAGIC | Incremental processing | No (full reprocess each run) | Yes (only new files) |
# MAGIC | Scheduling & monitoring | Manual / notebook job | Built-in |
# MAGIC | Error handling | Manual | Automatic retries |
# MAGIC | Speed to first result | Faster (no pipeline deploy) | Slower initial setup |
# MAGIC | Production-readiness | Demo / exploration | Production |
# MAGIC
# MAGIC ---

# COMMAND ----------

# Set your variables here.

catalog: str = 'your_catalog'
schema: str = 'your_schema'
source_path: str = 'path_to_your_files';


# COMMAND ----------

# DBTITLE 1,Configuration

# ============================================================
# INTERACTIVE CONFIGURATION
# Set your catalog, schema, and source path
# ============================================================

spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

# Source path is defined as a Python variable in the cell above (sourcepath)

display(spark.sql("SELECT current_catalog() AS catalog, current_schema() AS schema"))

# COMMAND ----------

# DBTITLE 1,Bronze: Ingest Raw Files
# ============================================================
# BRONZE: Load raw binary files into a Delta table
# ============================================================
# This is a one-shot batch load (not incremental).
# Re-run this cell to pick up new files.
# 
# Column Guide:
#   path              : Full URI of the source file
#   content           : Raw binary bytes
#   file_name         : Extracted filename (e.g. 'P&ID_rev4.pdf')
#   file_extension    : File extension lowercase (e.g. 'pdf', 'tiff')
#   file_size_bytes   : Size in bytes
#   file_modified_at  : Last-modified timestamp from source
#   _ingested_at      : When this row was loaded
# ============================================================


spark.sql(
  f"""
    CREATE OR REPLACE TABLE bronze_raw_documents
    AS SELECT
      path,
      content,
      regexp_extract(path, '[^/]+$', 0) AS file_name,
      LOWER(regexp_extract(path, '\\.([^.]+)$', 1)) AS file_extension,
      length(content) AS file_size_bytes,
      _metadata.file_modification_time AS file_modified_at,
      current_timestamp() AS _ingested_at
    FROM read_files(
      {source_path},
      format => 'binaryFile'
    )
""")

# COMMAND ----------

# DBTITLE 1,Verify Bronze Load
# MAGIC %sql
# MAGIC -- Quick check: what did we ingest?
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_files,
# MAGIC   SUM(file_size_bytes) / (1024 * 1024) AS total_size_mb,
# MAGIC   COUNT(DISTINCT file_extension) AS distinct_formats,
# MAGIC   collect_set(file_extension) AS formats_found
# MAGIC FROM bronze_raw_documents;

# COMMAND ----------

# DBTITLE 1,Silver: Parse Documents
# MAGIC %sql 
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- SILVER: Parse documents with ai_parse_document()
# MAGIC -- ============================================================
# MAGIC -- Extracts full structural content from each document.
# MAGIC -- Figure descriptions enabled for engineering drawings.
# MAGIC -- 
# MAGIC -- Column Guide:
# MAGIC -- path                 : Source file (join key to bronze)
# MAGIC -- file_name            : Filename for filtering
# MAGIC -- file_extension       : File type
# MAGIC -- file_size_bytes      : Original size
# MAGIC -- file_modified_at     : Source last-modified time
# MAGIC -- _ingested_at         : When bronze loaded this file
# MAGIC -- _parsed_at           : When parsing completed
# MAGIC -- parse_success        : TRUE = parsed OK, FALSE = error
# MAGIC -- parse_error          : Error details (NULL if success)
# MAGIC -- num_pages            : Total pages in document
# MAGIC -- num_elements         : Total structural elements found
# MAGIC -- document_title       : First title element (if any)
# MAGIC -- has_tables           : Document contains tables?
# MAGIC -- has_figures          : Document contains figures/drawings?
# MAGIC -- element_type_summary : Map of {element_type: count}
# MAGIC -- parsed_doc           : Full VARIANT (for ai_extract, ai_classify, ai_query)
# MAGIC -- full_text            : All text concatenated (for full-text search)
# MAGIC -- ============================================================
# MAGIC
# MAGIC
# MAGIC CREATE OR REPLACE TABLE silver_parsed_documents
# MAGIC COMMENT 'Parsed document structure and metadata. One row per source document.'
# MAGIC AS
# MAGIC WITH parsed AS (
# MAGIC   SELECT
# MAGIC     path,
# MAGIC     file_name,
# MAGIC     file_extension,
# MAGIC     file_size_bytes,
# MAGIC     file_modified_at,
# MAGIC     _ingested_at,
# MAGIC     current_timestamp() AS _parsed_at,
# MAGIC     ai_parse_document(
# MAGIC       content,
# MAGIC       MAP(
# MAGIC         'version', '2.0',
# MAGIC         'descriptionElementTypes', '*'
# MAGIC       )
# MAGIC     ) AS parsed_doc
# MAGIC   FROM bronze_raw_documents
# MAGIC )
# MAGIC SELECT
# MAGIC   path,
# MAGIC   file_name,
# MAGIC   file_extension,
# MAGIC   file_size_bytes,
# MAGIC   file_modified_at,
# MAGIC   _ingested_at,
# MAGIC   _parsed_at,
# MAGIC
# MAGIC   -- Parse status
# MAGIC   try_cast(parsed_doc:error_status AS STRING) IS NULL AS parse_success,
# MAGIC   try_cast(parsed_doc:error_status AS STRING) AS parse_error,
# MAGIC
# MAGIC   -- Document stats
# MAGIC   size(try_cast(parsed_doc:document:pages AS ARRAY<VARIANT>)) AS num_pages,
# MAGIC   size(try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>)) AS num_elements,
# MAGIC
# MAGIC   -- Quick-access metadata
# MAGIC   try_cast(
# MAGIC     filter(
# MAGIC       try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>),
# MAGIC       e -> try_cast(e:type AS STRING) = 'title'
# MAGIC     )[0]:content AS STRING
# MAGIC   ) AS document_title,
# MAGIC
# MAGIC   exists(
# MAGIC     try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>),
# MAGIC     e -> try_cast(e:type AS STRING) = 'table'
# MAGIC   ) AS has_tables,
# MAGIC
# MAGIC   exists(
# MAGIC     try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>),
# MAGIC     e -> try_cast(e:type AS STRING) = 'figure'
# MAGIC   ) AS has_figures,
# MAGIC
# MAGIC   -- Element type distribution
# MAGIC   map_from_entries(
# MAGIC     transform(
# MAGIC       array_distinct(
# MAGIC         transform(
# MAGIC           try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>),
# MAGIC           e -> try_cast(e:type AS STRING)
# MAGIC         )
# MAGIC       ),
# MAGIC       t -> struct(
# MAGIC         t,
# MAGIC         size(filter(
# MAGIC           try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>),
# MAGIC           e -> try_cast(e:type AS STRING) = t
# MAGIC         ))
# MAGIC       )
# MAGIC     )
# MAGIC   ) AS element_type_summary,
# MAGIC
# MAGIC   -- Full parsed VARIANT for downstream AI functions
# MAGIC   parsed_doc,
# MAGIC
# MAGIC   -- Concatenated text for search
# MAGIC   concat_ws('\n\n',
# MAGIC     transform(
# MAGIC       try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>),
# MAGIC       element -> try_cast(element:content AS STRING)
# MAGIC     )
# MAGIC   ) AS full_text
# MAGIC
# MAGIC FROM parsed
# MAGIC WHERE try_cast(parsed_doc:error_status AS STRING) IS NULL
# MAGIC

# COMMAND ----------

# DBTITLE 1,Silver Stats
# MAGIC %sql
# MAGIC -- Parsing summary: how did it go?
# MAGIC SELECT
# MAGIC   COUNT(*) AS documents_parsed,
# MAGIC   SUM(num_pages) AS total_pages,
# MAGIC   SUM(num_elements) AS total_elements,
# MAGIC   SUM(CASE WHEN has_tables THEN 1 ELSE 0 END) AS docs_with_tables,
# MAGIC   SUM(CASE WHEN has_figures THEN 1 ELSE 0 END) AS docs_with_figures,
# MAGIC   AVG(num_pages) AS avg_pages_per_doc
# MAGIC FROM silver_parsed_documents;

# COMMAND ----------

# DBTITLE 1,Gold: Explode Elements
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- GOLD: Explode elements into one-row-per-element table
# MAGIC -- ============================================================
# MAGIC -- Each row = one structural piece of a document.
# MAGIC -- This is the table your team will query for knowledge retrieval.
# MAGIC --
# MAGIC -- Column Guide:
# MAGIC --   element_id         : Deterministic PK (hash of file + position)
# MAGIC --   path               : Source file URI
# MAGIC --   file_name          : Source filename
# MAGIC --   file_extension     : File type (pdf, tiff, docx, etc.)
# MAGIC --   document_title     : Detected document title (NULL if none)
# MAGIC --   element_position   : 0-based order in the document
# MAGIC --   element_type       : text | table | figure | title | section_header |
# MAGIC --                        caption | page_header | page_footer | page_number | footnote
# MAGIC --   element_content    : The actual extracted content
# MAGIC --                        (plain text for paragraphs, HTML for tables,
# MAGIC --                         AI description for figures)
# MAGIC --   content_length     : Character length of element_content
# MAGIC --   section_context    : The section this element belongs to
# MAGIC --                        (last section_header before this element)
# MAGIC --   file_modified_at   : S3 last-modified time of the source
# MAGIC --   _parsed_at         : When parsing was performed
# MAGIC -- ============================================================
# MAGIC
# MAGIC
# MAGIC CREATE OR REPLACE TABLE gold_document_elements
# MAGIC COMMENT 'One row per document element. Primary table for knowledge retrieval, search, and RAG.'
# MAGIC TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
# MAGIC AS
# MAGIC SELECT
# MAGIC   -- Deterministic primary key for dedup and Vector Search
# MAGIC   md5(concat(path, '::', cast(element.pos AS STRING))) AS element_id,
# MAGIC
# MAGIC   -- Source document identifiers
# MAGIC   path,
# MAGIC   file_name,
# MAGIC   file_extension,
# MAGIC   document_title,
# MAGIC
# MAGIC   -- Element details
# MAGIC   element.pos AS element_position,
# MAGIC   try_cast(element.val:type AS STRING) AS element_type,
# MAGIC   try_cast(element.val:content AS STRING) AS element_content,
# MAGIC   length(try_cast(element.val:content AS STRING)) AS content_length,
# MAGIC
# MAGIC   -- Section context: which section does this element belong to?
# MAGIC   try_cast(
# MAGIC     try_element_at(
# MAGIC       filter(
# MAGIC         slice(try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>), 1, CAST(element.pos AS INT)),
# MAGIC         e -> try_cast(e:type AS STRING) = 'section_header'
# MAGIC       ),
# MAGIC       -1
# MAGIC     ):content AS STRING
# MAGIC   ) AS section_context,
# MAGIC
# MAGIC   -- Timestamps for lineage
# MAGIC   file_modified_at,
# MAGIC   _parsed_at
# MAGIC
# MAGIC FROM silver_parsed_documents,
# MAGIC   LATERAL posexplode(try_cast(parsed_doc:document:elements AS ARRAY<VARIANT>)) AS element(pos, val)
# MAGIC WHERE try_cast(element.val:content AS STRING) IS NOT NULL
# MAGIC   AND length(try_cast(element.val:content AS STRING)) > 0
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select * from gold_document_elements;

# COMMAND ----------

# DBTITLE 1,Gold Stats
# MAGIC %sql
# MAGIC -- Gold layer summary: element distribution
# MAGIC SELECT
# MAGIC   element_type,
# MAGIC   COUNT(*) AS element_count,
# MAGIC   AVG(content_length) AS avg_content_length,
# MAGIC   MIN(content_length) AS min_length,
# MAGIC   MAX(content_length) AS max_length
# MAGIC FROM gold_document_elements
# MAGIC GROUP BY element_type
# MAGIC ORDER BY element_count DESC;

# COMMAND ----------

# DBTITLE 1,Browse Document Elements
# MAGIC %sql
# MAGIC -- Browse elements with full context
# MAGIC -- Change the WHERE clause to explore specific docs or element types
# MAGIC SELECT
# MAGIC   file_name,
# MAGIC   document_title,
# MAGIC   element_position,
# MAGIC   element_type,
# MAGIC   section_context,
# MAGIC   LEFT(element_content, 300) AS content_preview
# MAGIC FROM gold_document_elements
# MAGIC -- WHERE element_type = 'figure'           -- uncomment to see only figures
# MAGIC -- WHERE element_type = 'table'            -- uncomment to see only tables
# MAGIC -- WHERE file_name LIKE '%P&ID%'           -- uncomment to filter by filename
# MAGIC ORDER BY file_name, element_position
# MAGIC LIMIT 50;

# COMMAND ----------

# DBTITLE 1,Search Knowledge Base
# MAGIC %sql
# MAGIC -- Full-text search across the knowledge repository
# MAGIC -- Replace 'your search term' with what you're looking for
# MAGIC SELECT
# MAGIC   file_name,
# MAGIC   document_title,
# MAGIC   element_type,
# MAGIC   section_context,
# MAGIC   element_content
# MAGIC FROM gold_document_elements
# MAGIC WHERE LOWER(element_content) LIKE '%dollar%'
# MAGIC ORDER BY file_name, element_position;

# COMMAND ----------

# DBTITLE 1,Document Inventory
# MAGIC %sql
# MAGIC -- Document inventory: what's in the knowledge base?
# MAGIC SELECT
# MAGIC   file_name,
# MAGIC   file_extension,
# MAGIC   document_title,
# MAGIC   num_pages,
# MAGIC   num_elements,
# MAGIC   has_tables,
# MAGIC   has_figures,
# MAGIC   element_type_summary,
# MAGIC   ROUND(file_size_bytes / 1024.0, 1) AS file_size_kb,
# MAGIC   file_modified_at
# MAGIC FROM silver_parsed_documents
# MAGIC ORDER BY file_modified_at DESC;