-- Databricks notebook source
CREATE WIDGET TEXT catalog DEFAULT 'workspace';

-- COMMAND ----------

-- Isolate Medallion layers and pipeline telemetry under separate Unity Catalog schemas
USE CATALOG IDENTIFIER(:catalog);

CREATE SCHEMA IF NOT EXISTS bronze COMMENT 'Raw Auto Loader landings with rescued data and audit columns';
CREATE SCHEMA IF NOT EXISTS silver COMMENT 'Deduplicated, schema-enforced tables and quarantine rejects';
CREATE SCHEMA IF NOT EXISTS gold COMMENT 'Business-grain aggregations ready for BI and SQL analytics';
CREATE SCHEMA IF NOT EXISTS ops COMMENT 'Pipeline observability metrics and Auto Loader checkpoints';
CREATE SCHEMA IF NOT EXISTS gold_sdp COMMENT 'Target schema for optional Lakeflow declarative pipeline';

-- COMMAND ----------

-- Managed UC Volumes keep raw drops and Auto Loader checkpoints isolated inside governance boundaries
CREATE VOLUME IF NOT EXISTS default.raw_files;
CREATE VOLUME IF NOT EXISTS bronze.raw_files;
CREATE VOLUME IF NOT EXISTS ops.checkpoints;

-- COMMAND ----------

-- Least-privilege governance baseline (replace group principals with your workspace groups before applying)
-- GRANT USE CATALOG ON CATALOG workspace TO `data_engineers`;
-- GRANT USE SCHEMA, SELECT ON SCHEMA gold TO `bi_analysts`;
-- GRANT ALL PRIVILEGES ON SCHEMA bronze TO `data_engineers`;
-- GRANT ALL PRIVILEGES ON SCHEMA silver TO `data_engineers`;
-- GRANT ALL PRIVILEGES ON SCHEMA gold TO `data_engineers`;
-- GRANT USE SCHEMA, SELECT ON SCHEMA ops TO `data_engineers`;

-- Optional Unity Catalog tag metadata for discovery and lineage
ALTER SCHEMA gold SET TAGS ('domain' = 'smart_city', 'tier' = 'curated');
ALTER SCHEMA silver SET TAGS ('domain' = 'smart_city', 'tier' = 'validated');
ALTER SCHEMA bronze SET TAGS ('domain' = 'smart_city', 'tier' = 'raw');
