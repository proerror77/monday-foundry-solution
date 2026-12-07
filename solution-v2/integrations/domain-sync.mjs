// Syncs Postgres `inventory` (`sources.*`) Business Domain records into MDN Foundry via native
// `postgres_readonly` Data Connections & Pipelines, waits for Indexing, and invokes `RelateDomainRecords`.
import { DOMAIN_SOURCE_DOMAINS, DOMAIN_SOURCES, DOMAIN_TYPES_BY_DOMAIN } from '../resources/domains.mjs';
import { collectDomain, loadDomainManifestFromDir } from './domain-collectors.mjs';
import { validateDomainRows, writeDomainSyncRun } from './domain-store.mjs';
import { inventoryWriter } from './inventory.mjs';
import { assertSqlSchema, DEFAULT_SOURCE_SECRET, PIPELINE_VERSION, waitForIndexTransactions } from './sync.mjs';

export const domainConnectionNameOf = type => `domain.${type}`;
export const domainPipelineNameOf = type => `domain.${type}`;
export const domainDatasourceNameOf = type => `${type}Source`;

export const domainQueryFor = (type, schema = 'sources') => {
  if (!Object.hasOwn(DOMAIN_SOURCES, type)) throw new Error(`Unknown Business Domain source type: ${type}`);
  const safeSchema = assertSqlSchema(schema);
  return `SELECT key, properties, domain, source_name, observed_at, last_run_id FROM "${safeSchema}".records WHERE kind = '${type}' ORDER BY key`;
};

/**
 * Idempotently registers `postgres_readonly` Data Connections and Pipelines for the requested Business Domains.
 * Requires a principal with definition-edit and `ingest_source` privileges on those Domains (`operator`).
 */
export async function ensureDomainPipelines(operatorClient, {
  domains = DOMAIN_SOURCE_DOMAINS,
  host = 'postgres',
  port = 5432,
  database = 'inventory',
  schema = 'sources',
  secretRef = DEFAULT_SOURCE_SECRET,
} = {}) {
  const registered = new Map();
  for (const domain of domains) {
    if (!DOMAIN_SOURCE_DOMAINS.includes(domain)) throw new Error(`Unknown Business Domain: ${domain}`);
    for (const type of DOMAIN_TYPES_BY_DOMAIN[domain]) {
      const connectionName = domainConnectionNameOf(type);
      const datasource = domainDatasourceNameOf(type);
      const connection = await operatorClient.service('register_data_connection', {
        name: connectionName,
        kind: 'postgres_readonly',
        datasource,
        config: { host, port, database, schema, query: domainQueryFor(type, schema), ssl: false },
        secretRef,
        syncMode: 'snapshot',
      });
      const pipeline = await operatorClient.service('register_pipeline', {
        name: domainPipelineNameOf(type),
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
      registered.set(type, { domain, connection, pipeline });
    }
  }
  return registered;
}

/**
 * Captures immutable input snapshots from Postgres `inventory` (`sources.*`), runs Pipelines for the selected
 * Domains, waits for Indexing to apply every batch, and invokes `RelateDomainRecords` for each synced Domain.
 *
 * `runnerForDomain` optionally maps each Domain name to its least-privilege Foundry client (e.g., `data-agent`
 * for `Data`, `trading-operations-agent` for `Trading`, `operator` for marked `Research` artifacts).
 */
export async function syncDomainsToFoundry({
  operatorClient,
  runnerClient = operatorClient,
  runnerForDomain,
  domains = DOMAIN_SOURCE_DOMAINS,
  observedAt = new Date().toISOString(),
  connectionOptions,
  pollMs = 100,
  timeoutMs = 60_000,
}) {
  const selected = [...new Set(domains)];
  const registered = await ensureDomainPipelines(operatorClient, { domains: selected, ...connectionOptions });
  const pipelines = [];
  for (const domain of selected) {
    const runner = runnerForDomain ? (runnerForDomain(domain) ?? runnerClient) : runnerClient;
    for (const type of DOMAIN_TYPES_BY_DOMAIN[domain]) {
      const { pipeline } = registered.get(type);
      const snapshot = await runner.service('capture_input_snapshot', {
        connectionName: domainConnectionNameOf(type),
        observedAt,
      });
      const build = await runner.service('run_pipeline', {
        pipelineId: pipeline.id,
        inputSnapshots: { rows: snapshot.id },
        mode: 'full',
        observedAt,
      });
      if (build.state !== 'succeeded' || build.quarantinedRows > 0) {
        throw new Error(`Pipeline ${pipeline.name} finished ${build.state} with ${build.quarantinedRows} quarantined rows`);
      }
      const indexed = await waitForIndexTransactions(runner, build.indexTxIds ?? [], { pollMs, timeoutMs });
      pipelines.push({
        domain,
        type,
        connection: domainConnectionNameOf(type),
        snapshotId: snapshot.id,
        rowCount: snapshot.rowCount,
        buildId: build.id,
        emittedRows: build.emittedRows,
        indexedTransactions: indexed.length,
      });
    }
  }

  const related = [];
  for (const domain of selected) {
    const runner = runnerForDomain ? (runnerForDomain(domain) ?? runnerClient) : runnerClient;
    await runner.apply('RelateDomainRecords', { domain });
    related.push(domain);
  }
  return { observedAt, pipelines, related };
}

/**
 * Full workstation read-only Business Domain sync orchestrator:
 * collect & redact -> validate -> write Postgres `inventory` (`sources.*`) -> Foundry Data Connections/Pipelines -> RelateDomainRecords.
 */
export async function collectAndSyncDomains({
  env,
  domains = DOMAIN_SOURCE_DOMAINS,
  fixture,
  manifestDir,
  at = fixture?.at ?? new Date().toISOString(),
  dryRun = false,
  inventoryOnly = false,
  syncOnly = false,
  execSql,
  operatorClient,
  runnerClient,
  runnerForDomain,
  connectionOptions,
} = {}) {
  const selected = [...new Set(domains)];
  for (const domain of selected) {
    if (!DOMAIN_SOURCE_DOMAINS.includes(domain)) throw new Error(`Unknown Business Domain: ${domain}`);
  }

  const runs = [];
  if (!syncOnly) {
    for (const domain of selected) {
      const manifest = fixture
        ? (fixture.domains?.[domain] ?? fixture[domain] ?? fixture[domain.toLowerCase()])
        : manifestDir
          ? loadDomainManifestFromDir(manifestDir, domain)
          : undefined;
      if (!manifest) {
        throw new Error(`No read-only source manifest provided for Domain ${domain} (pass --fixture or --manifest-dir)`);
      }
      const run = collectDomain(domain, manifest, { at });
      validateDomainRows(run.rows, domain);
      runs.push(run);
    }
  }

  if (dryRun) {
    return {
      mode: 'dry-run',
      at,
      runs: runs.map(({ domain, sourceName, scope, collector, complete, rows, inputs }) => ({
        domain,
        sourceName,
        scope,
        collector,
        complete,
        rowCount: rows.length,
        kinds: Object.fromEntries([...new Set(rows.map(r => r.kind))].sort().map(k => [k, rows.filter(r => r.kind === k).length])),
        inputs,
      })),
    };
  }

  const writer = execSql ?? (env ? inventoryWriter(env) : undefined);
  const recorded = [];
  if (!syncOnly) {
    if (!writer) throw new Error('An environment or inventory SQL executor is required');
    for (const run of runs) {
      recorded.push(await writeDomainSyncRun(writer, run));
    }
  }

  if (inventoryOnly) {
    return { mode: 'inventory-only', at, recorded };
  }

  const operator = operatorClient ?? (env ? await env.client('operator') : undefined);
  if (!operator) throw new Error('An environment or Foundry operator client is required');
  const sync = await syncDomainsToFoundry({
    operatorClient: operator,
    runnerClient: runnerClient ?? operator,
    runnerForDomain,
    domains: syncOnly ? selected : runs.map(r => r.domain),
    observedAt: at,
    connectionOptions,
  });

  return { mode: syncOnly ? 'sync-only' : 'collect-and-sync', at, recorded, sync };
}
