// Idempotent provisioning of the Postgres `inventory` catalogue store and its least-privilege roles.
// Runs on every bootstrap so existing volumes upgrade cleanly without data loss, and passwords stay
// synced with the host secrets and sealed source bundle.
import { readFileSync } from 'node:fs';
import pg from 'pg';

export const INVENTORY_SCHEMA_SQL = `
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA IF NOT EXISTS catalogue AUTHORIZATION inventory_writer;
ALTER SCHEMA catalogue OWNER TO inventory_writer;
REVOKE ALL ON SCHEMA catalogue FROM PUBLIC;
GRANT USAGE ON SCHEMA catalogue TO inventory_reader;

CREATE TABLE IF NOT EXISTS catalogue.discovery_runs (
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
CREATE INDEX IF NOT EXISTS discovery_runs_provider_observed
  ON catalogue.discovery_runs (provider, observed_at DESC);

CREATE TABLE IF NOT EXISTS catalogue.resources (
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
CREATE INDEX IF NOT EXISTS resources_provider_kind
  ON catalogue.resources (provider, kind);

ALTER TABLE catalogue.discovery_runs OWNER TO inventory_writer;
ALTER TABLE catalogue.resources OWNER TO inventory_writer;
REVOKE ALL ON ALL TABLES IN SCHEMA catalogue FROM PUBLIC, inventory_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA catalogue TO inventory_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE inventory_writer IN SCHEMA catalogue
  GRANT SELECT ON TABLES TO inventory_reader;

CREATE SCHEMA IF NOT EXISTS sources AUTHORIZATION inventory_writer;
ALTER SCHEMA sources OWNER TO inventory_writer;
REVOKE ALL ON SCHEMA sources FROM PUBLIC;
GRANT USAGE ON SCHEMA sources TO inventory_reader;

CREATE TABLE IF NOT EXISTS sources.sync_runs (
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
CREATE INDEX IF NOT EXISTS sync_runs_domain_observed
  ON sources.sync_runs (domain, observed_at DESC);

CREATE TABLE IF NOT EXISTS sources.records (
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
CREATE INDEX IF NOT EXISTS records_domain_kind
  ON sources.records (domain, kind);

ALTER TABLE sources.sync_runs OWNER TO inventory_writer;
ALTER TABLE sources.records OWNER TO inventory_writer;
REVOKE ALL ON ALL TABLES IN SCHEMA sources FROM PUBLIC, inventory_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA sources TO inventory_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE inventory_writer IN SCHEMA sources
  GRANT SELECT ON TABLES TO inventory_reader;
`;

const secret = name => readFileSync(`/run/secrets/${name}`, 'utf8').trim();

export async function ensureInventory({
  host = 'postgres',
  port = 5432,
  adminPassword = secret('postgres_password'),
  writerPassword = secret('inventory_writer_password'),
  readerPassword = secret('inventory_reader_password'),
} = {}) {
  const admin = new pg.Client({ host, port, database: 'postgres', user: 'postgres', password: adminPassword });
  await admin.connect();
  try {
    const attrs = 'LOGIN NOBYPASSRLS NOSUPERUSER NOCREATEDB NOCREATEROLE';
    for (const [role, password] of [['inventory_writer', writerPassword], ['inventory_reader', readerPassword]]) {
      if (!password) throw new Error(`Missing password for ${role}`);
      const exists = (await admin.query('SELECT 1 FROM pg_roles WHERE rolname = $1', [role])).rowCount > 0;
      const literal = admin.escapeLiteral(password);
      await admin.query(exists ? `ALTER ROLE ${role} WITH ${attrs} PASSWORD ${literal}` : `CREATE ROLE ${role} ${attrs} PASSWORD ${literal}`);
    }
    const dbExists = (await admin.query("SELECT 1 FROM pg_database WHERE datname = 'inventory'")).rowCount > 0;
    if (!dbExists) await admin.query('CREATE DATABASE inventory OWNER inventory_writer');
    await admin.query('ALTER DATABASE inventory OWNER TO inventory_writer');
    await admin.query('REVOKE ALL ON DATABASE inventory FROM PUBLIC');
    await admin.query('GRANT CONNECT ON DATABASE inventory TO inventory_writer, inventory_reader');
    await admin.query('REVOKE ALL ON DATABASE monday FROM PUBLIC, inventory_writer, inventory_reader');
    await admin.query('GRANT CONNECT ON DATABASE monday TO monday_runtime');
  } finally {
    await admin.end();
  }

  const inventory = new pg.Client({ host, port, database: 'inventory', user: 'postgres', password: adminPassword });
  await inventory.connect();
  try {
    await inventory.query(INVENTORY_SCHEMA_SQL);
  } finally {
    await inventory.end();
  }
}
