
CREATE SCHEMA IF NOT EXISTS workspace.landing
    COMMENT 'Raw files as downloaded from source, before loading into tables';

CREATE SCHEMA IF NOT EXISTS workspace.bronze
    COMMENT 'Raw data loaded 1:1 from landing files into Delta tables';

CREATE SCHEMA IF NOT EXISTS workspace.silver
    COMMENT 'Cleaned and typed data, deduplicated';

CREATE SCHEMA IF NOT EXISTS workspace.gold
    COMMENT 'Business-ready data: dimensional model (facts and dimensions)';

-- Requires a storage credential (IAM role with read-only access to the bucket)
-- and an external location for s3://hubserr-wiki-pageviews-landing/ (Databricks: Catalog -> Connect)
CREATE EXTERNAL VOLUME IF NOT EXISTS workspace.landing.pageviews_s3
    LOCATION 's3://hubserr-wiki-pageviews-landing/pageviews/'
    COMMENT 'Raw Wikimedia pageview dump files (.gz)';
