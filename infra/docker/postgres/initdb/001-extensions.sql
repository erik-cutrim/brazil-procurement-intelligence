-- Runs once, when the postgres data volume is initialised (docker-entrypoint-initdb.d).
CREATE EXTENSION IF NOT EXISTS vector;
