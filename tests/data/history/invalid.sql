CREATE MATERIALIZED VIEW conflict TO destination POPULATE AS SELECT message AS label FROM logs;
ALTER TABLE collected MODIFY QUERY SELECT message AS missing, severity_number AS level FROM logs;
