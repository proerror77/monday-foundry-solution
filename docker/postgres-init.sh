#!/bin/sh
# First start only. Two roles for Foundry (monday_admin owns the schema and runs only in the one-shot
# bootstrap; monday_runtime owns nothing and cannot bypass row-level security) and two roles for the
# discovery catalogue store (inventory_writer writes runs and rows; inventory_reader is SELECT-only).
set -eu
admin=$(cat /run/secrets/monday_admin_password)
runtime=$(cat /run/secrets/monday_runtime_password)
writer=$(cat /run/secrets/inventory_writer_password)
reader=$(cat /run/secrets/inventory_reader_password)
psql -v ON_ERROR_STOP=1 -U postgres -v admin="$admin" -v runtime="$runtime" -v writer="$writer" -v reader="$reader" <<'SQL'
CREATE ROLE monday_admin LOGIN BYPASSRLS PASSWORD :'admin';
CREATE ROLE monday_runtime LOGIN NOBYPASSRLS PASSWORD :'runtime';
CREATE ROLE inventory_writer LOGIN NOBYPASSRLS NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'writer';
CREATE ROLE inventory_reader LOGIN NOBYPASSRLS NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'reader';
CREATE DATABASE monday OWNER monday_admin;
REVOKE ALL ON DATABASE monday FROM PUBLIC, inventory_writer, inventory_reader;
GRANT CONNECT ON DATABASE monday TO monday_runtime;
CREATE DATABASE inventory OWNER inventory_writer;
REVOKE ALL ON DATABASE inventory FROM PUBLIC;
GRANT CONNECT ON DATABASE inventory TO inventory_writer, inventory_reader;
\connect monday
CREATE EXTENSION btree_gist;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
\connect inventory
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA catalogue AUTHORIZATION inventory_writer;
REVOKE ALL ON SCHEMA catalogue FROM PUBLIC;
GRANT USAGE ON SCHEMA catalogue TO inventory_reader;
CREATE TABLE catalogue.discovery_runs (
  run_id text PRIMARY KEY,
  provider text NOT NULL,
  scope text NOT NULL,
  adapter text NOT NULL,
  cli_version text,
  observed_at timestamptz NOT NULL,
  complete boolean NOT NULL,
  commands jsonb NOT NULL,
  row_count integer NOT NULL DEFAULT 0,
  unknown_marked integer NOT NULL DEFAULT 0,
  recorded_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX discovery_runs_provider_observed ON catalogue.discovery_runs (provider, observed_at DESC);
CREATE TABLE catalogue.resources (
  provider text NOT NULL,
  kind text NOT NULL,
  key text NOT NULL,
  properties jsonb NOT NULL,
  last_run_id text NOT NULL REFERENCES catalogue.discovery_runs(run_id),
  observed_at timestamptz NOT NULL,
  missing_since timestamptz,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (kind, key)
);
CREATE INDEX resources_provider_kind ON catalogue.resources (provider, kind);
ALTER TABLE catalogue.discovery_runs OWNER TO inventory_writer;
ALTER TABLE catalogue.resources OWNER TO inventory_writer;
REVOKE ALL ON ALL TABLES IN SCHEMA catalogue FROM PUBLIC, inventory_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA catalogue TO inventory_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE inventory_writer IN SCHEMA catalogue GRANT SELECT ON TABLES TO inventory_reader;
CREATE SCHEMA sources AUTHORIZATION inventory_writer;
REVOKE ALL ON SCHEMA sources FROM PUBLIC;
GRANT USAGE ON SCHEMA sources TO inventory_reader;
CREATE TABLE sources.sync_runs (
  run_id text PRIMARY KEY,
  domain text NOT NULL,
  source_name text NOT NULL,
  scope text NOT NULL,
  collector text NOT NULL,
  observed_at timestamptz NOT NULL,
  complete boolean NOT NULL,
  inputs jsonb NOT NULL,
  row_count integer NOT NULL DEFAULT 0,
  unknown_marked integer NOT NULL DEFAULT 0,
  recorded_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX sync_runs_domain_observed ON sources.sync_runs (domain, observed_at DESC);
CREATE TABLE sources.records (
  domain text NOT NULL,
  source_name text NOT NULL,
  kind text NOT NULL,
  key text NOT NULL,
  properties jsonb NOT NULL,
  last_run_id text NOT NULL REFERENCES sources.sync_runs(run_id),
  observed_at timestamptz NOT NULL,
  missing_since timestamptz,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (kind, key)
);
CREATE INDEX records_domain_kind ON sources.records (domain, kind);
ALTER TABLE sources.sync_runs OWNER TO inventory_writer;
ALTER TABLE sources.records OWNER TO inventory_writer;
REVOKE ALL ON ALL TABLES IN SCHEMA sources FROM PUBLIC, inventory_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA sources TO inventory_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE inventory_writer IN SCHEMA sources GRANT SELECT ON TABLES TO inventory_reader;
SQL
