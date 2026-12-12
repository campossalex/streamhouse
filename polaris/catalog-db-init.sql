-- Polaris keeps its tables in the schema polaris_schema (selected through the JDBC
-- driver's currentSchema), but does not create the schema itself. Run by the
-- postgres image on catalog-db's first start.
CREATE SCHEMA IF NOT EXISTS polaris_schema;
