// Syncs the Postgres `inventory` resource catalogue into MDN Foundry through native `postgres_readonly`
// Data Connections and Pipelines, waits for Indexing to apply each build, and invokes RelateProviderResources.
import { setTimeout as delay } from 'node:timers/promises';
import { CATALOGUE } from '../resources/catalogue.mjs';

export const CATALOGUE_TYPES = Object.keys(CATALOGUE);
export const PIPELINE_VERSION = '1.0.0';
export const DEFAULT_SOURCE_SECRET = 'inventory-reader';

export const connectionNameOf = type => `catalogue.${type}`;
export const pipelineNameOf = type => `catalogue.${type}`;
export const datasourceNameOf = type => `${type}Catalogue`;

const SQL_SCHEMA_RE = /^[a-z_][a-z0-9_]*$/;

export function assertSqlSchema(schema) {
  if (typeof schema !== 'string' || !SQL_SCHEMA_RE.test(schema)) {
    throw new Error(`Invalid SQL schema identifier: ${String(schema)}`);
  }
  return schema;
}

export const catalogueQueryFor = (type, schema = 'catalogue') => {
  if (!Object.hasOwn(CATALOGUE, type)) throw new Error(`Unknown catalogue type: ${type}`);
  const safeSchema = assertSqlSchema(schema);
  return `SELECT key, properties, provider, observed_at, last_run_id FROM "${safeSchema}".resources WHERE kind = '${type}' ORDER BY key`;
};

/**
 * Idempotently registers all 12 `postgres_readonly` Data Connections and 12 Pipelines in Foundry.
 * Requires a principal with definition-edit and `ingest_source` privileges on the catalogue Domains (`operator`).
 */
export async function ensureCataloguePipelines(operatorClient, {
  host = 'postgres',
  port = 5432,
  database = 'inventory',
  schema = 'catalogue',
  secretRef = DEFAULT_SOURCE_SECRET,
} = {}) {
  const registered = new Map();
  for (const type of CATALOGUE_TYPES) {
    const connectionName = connectionNameOf(type);
    const datasource = datasourceNameOf(type);
    const connection = await operatorClient.service('register_data_connection', {
      name: connectionName,
      kind: 'postgres_readonly',
      datasource,
      config: { host, port, database, schema, query: catalogueQueryFor(type, schema), ssl: false },
      secretRef,
      syncMode: 'snapshot',
    });
    const pipeline = await operatorClient.service('register_pipeline', {
      name: pipelineNameOf(type),
      version: PIPELINE_VERSION,
      targetDatasource: datasource,
      definition: {
        fullSyncBehavior: 'upsert',
        primaryInput: 'rows',
        inputs: [{ alias: 'rows', connectionName }],
        steps: [],
        expectations: [
          { name: 'primary_key', kind: 'primary_key', field: 'key', onFailure: 'abort_build' },
        ],
      },
    });
    registered.set(type, { connection, pipeline });
  }
  return registered;
}

/** Polls `index_status` until every index transaction from a pipeline build is applied. */
export async function waitForIndexTransactions(client, txIds, { pollMs = 100, timeoutMs = 180_000 } = {}) {
  const deadline = Date.now() + timeoutMs;
  const statuses = [];
  for (const id of txIds) {
    for (;;) {
      const status = await client.service('index_status', { id });
      if (status.state === 'applied') {
        statuses.push(status);
        break;
      }
      if (status.state === 'failed' || status.state === 'canceled') {
        throw new Error(`Index transaction ${id} (${status.source}) ${status.state}: ${status.error ?? 'unknown error'}`);
      }
      if (Date.now() >= deadline) {
        throw new Error(`Timed out waiting for index transaction ${id} (${status.source}), still ${status.state}`);
      }
      await delay(pollMs);
    }
  }
  return statuses;
}

/**
 * Captures immutable input snapshots from Postgres `inventory`, runs all 12 catalogue pipelines,
 * waits for Indexing to apply every batch, and invokes `RelateProviderResources` for each provider.
 */
export async function syncCatalogueToFoundry({
  operatorClient,
  runnerClient = operatorClient,
  providers,
  observedAt = new Date().toISOString(),
  connectionOptions,
  pollMs = 100,
  timeoutMs = 180_000,
}) {
  const registered = await ensureCataloguePipelines(operatorClient, connectionOptions);
  const pipelines = [];
  for (const type of CATALOGUE_TYPES) {
    const { pipeline } = registered.get(type);
    const snapshot = await runnerClient.service('capture_input_snapshot', {
      connectionName: connectionNameOf(type),
      observedAt,
    });
    const build = await runnerClient.service('run_pipeline', {
      pipelineId: pipeline.id,
      inputSnapshots: { rows: snapshot.id },
      mode: 'full',
      observedAt,
    });
    if (build.state !== 'succeeded' || build.quarantinedRows > 0) {
      throw new Error(`Pipeline ${pipeline.name} finished ${build.state} with ${build.quarantinedRows} quarantined rows`);
    }
    const indexed = await waitForIndexTransactions(runnerClient, build.indexTxIds ?? [], { pollMs, timeoutMs });
    pipelines.push({
      type,
      connection: connectionNameOf(type),
      snapshotId: snapshot.id,
      rowCount: snapshot.rowCount,
      buildId: build.id,
      emittedRows: build.emittedRows,
      indexedTransactions: indexed.length,
    });
  }

  const existingProviders = (await runnerClient.query({ type: 'CloudProvider', limit: 100 })).items.map(item => item.ref.id);
  const targets = providers?.length
    ? providers.filter(id => existingProviders.includes(id))
    : existingProviders;
  const related = [];
  for (const id of [...new Set(targets)].sort()) {
    await runnerClient.apply('RelateProviderResources', { provider: { type: 'CloudProvider', id } });
    related.push(id);
  }
  return { observedAt, pipelines, related };
}
