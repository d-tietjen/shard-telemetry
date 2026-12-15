CREATE TABLE logs (message String) ENGINE = Memory;
CREATE TABLE guarded (message String, CONSTRAINT refuse_block CHECK message != 'blocked') ENGINE = Memory;
CREATE MATERIALIZED VIEW gate TO guarded AS SELECT message FROM logs;
INSERT INTO logs (message) VALUES ('ok');
INSERT INTO logs (message) SETTINGS materialized_views_ignore_errors=0 VALUES ('blocked');
SELECT message FROM guarded ORDER BY message LIMIT 10;
SELECT message FROM logs ORDER BY message LIMIT 10;
