// Syncs Postgres `inventory` (`sources.*`) Business Domain records into MDN Foundry via native
// `postgres_readonly` Data Connections & Pipelines, waits for Indexing, and invokes `RelateDomainRecords`.
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document } from '../ontology/index.mjs';
import { DOMAIN_SOURCE_DOMAINS, DOMAIN_SOURCES, DOMAIN_TYPES_BY_DOMAIN, DUAL_PATH_TYPES } from '../resources/domains.mjs';
import { collectDomain, loadDomainManifestFromDir, verifyManifestIndex } from './domain-collectors.mjs';
import { validateDomainRows, writeDomainSyncRun } from './domain-store.mjs';
import { inventoryWriter } from './inventory.mjs';
import { assertSqlSchema, DEFAULT_SOURCE_SECRET, PIPELINE_VERSION, waitForIndexTransactions } from './sync.mjs';

const model = new Ontology(document);
const DUAL_PATH_SET = new Set(DUAL_PATH_TYPES);

/**
 * Live single-writer guard: before a read-only `*Source` pipeline runs for any dual-path type,
 * verifies that none of the incoming keys already exist in Foundry as an Action-authored object
 * (i.e. an object with zero pipeline lineage in `trace_object_lineage`).
 */
export async function verifyNoGovernanceOverwrite(operatorClient, runs) {
  for (const run of runs) {
    for (const row of run.rows) {
      if (!DUAL_PATH_SET.has(row.kind)) continue;
      const pk = model.object(row.kind).primaryKey;
      const existing = (await operatorClient.query({ type: row.kind, where: { [pk]: row.key } })).items[0];
      if (!existing) continue;
      const lineage = await operatorClient.service('trace_object_lineage', { object: { type: row.kind, id: row.key } });
      const hasPipelineLineage = Array.isArray(lineage?.records) && lineage.records.length > 0;
      if (!hasPipelineLineage) {
        throw new Error(`Single-writer violation: ${row.kind}/${row.key} already exists in Foundry as an Action-authored object and cannot be overwritten by ${row.kind}Source`);
      }
    }
  }
}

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
  types,
  host = 'postgres',
  port = 5432,
  database = 'inventory',
  schema = 'sources',
  secretRef = DEFAULT_SOURCE_SECRET,
} = {}) {
  if (types !== undefined && (!Array.isArray(types) || !types.length
      || types.some(t => !Object.hasOwn(DOMAIN_SOURCES, t) || !domains.includes(DOMAIN_SOURCES[t].domain)))) {
    throw new Error('Invalid Business Domain source selection');
  }
  const registered = new Map();
  for (const domain of domains) {
    if (!DOMAIN_SOURCE_DOMAINS.includes(domain)) throw new Error(`Unknown Business Domain: ${domain}`);
    for (const type of DOMAIN_TYPES_BY_DOMAIN[domain]) {
      if (types && !types.includes(type)) continue;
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
      if (!registered.has(type)) continue;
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
  requireIndex = false,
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

  let manifestIndex;
  const runs = [];
  if (!syncOnly) {
    if (manifestDir && !fixture) {
      manifestIndex = verifyManifestIndex(manifestDir, { domains: selected, requireIndex });
    } else if (requireIndex) {
      throw new Error('--require-index requires --manifest-dir');
    }
    for (const domain of selected) {
      const manifest = fixture
        ? (fixture.domains?.[domain] ?? fixture[domain] ?? fixture[domain.toLowerCase()])
        : manifestDir
          ? loadDomainManifestFromDir(manifestDir, domain, { index: manifestIndex })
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
      ...(manifestIndex?.present ? { manifestIndex: { schemaVersion: manifestIndex.schemaVersion, verified: manifestIndex.verified, domains: Object.keys(manifestIndex.entries).sort() } } : {}),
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

  const operator = !inventoryOnly ? (operatorClient ?? (env ? await env.client('operator') : undefined)) : undefined;
  if (!inventoryOnly && !operator) throw new Error('An environment or Foundry operator client is required');
  if (!inventoryOnly && !syncOnly && runs.length) {
    await verifyNoGovernanceOverwrite(operator, runs);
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
    return {
      mode: 'inventory-only',
      at,
      ...(manifestIndex?.present ? { manifestIndex: { schemaVersion: manifestIndex.schemaVersion, verified: manifestIndex.verified, domains: Object.keys(manifestIndex.entries).sort() } } : {}),
      recorded,
    };
  }

  const sync = await syncDomainsToFoundry({
    operatorClient: operator,
    runnerClient: runnerClient ?? operator,
    runnerForDomain,
    domains: syncOnly ? selected : runs.map(r => r.domain),
    observedAt: at,
    connectionOptions,
  });

  return {
    mode: syncOnly ? 'sync-only' : 'collect-and-sync',
    at,
    ...(manifestIndex?.present ? { manifestIndex: { schemaVersion: manifestIndex.schemaVersion, verified: manifestIndex.verified, domains: Object.keys(manifestIndex.entries).sort() } } : {}),
    recorded,
    sync,
  };
}
