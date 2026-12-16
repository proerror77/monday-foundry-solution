// Project a verified checkpoint. Never trust a monitor's status file or a supplied summary.
import { isDeepStrictEqual as equal } from 'node:util';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document, DOMAIN_RELATIONS } from '../ontology/index.mjs';
import { readerRefs } from './reader-profile.mjs';
import { collectDomain } from './domain-collectors.mjs';
import { validateDomainRows, writeDomainSyncRun } from './domain-store.mjs';
import { domainQueryFor, syncDomainsToFoundry } from './domain-sync.mjs';
import { verifyPaperMarket } from './paper-market.mjs';
import { paperManifest, PAPER_TYPES } from './paper-projection.mjs';

const local = new Ontology(document);
const relations = DOMAIN_RELATIONS.filter(r => PAPER_TYPES.includes(r.type));

function check(valid, message) {
  if (!valid) throw new Error(message);
}

async function preflight(client, target, secretRef) {
  check(client.organization === 'monday' && client.ontology === 'MondayV2', 'Unexpected paper target');
  const live = new Ontology(await client.service('raw_definition'));
  check(live.digest === local.digest && live.document.version === '2.4.0', 'Unexpected MondayV2 schema');
  const connections = (await client.service('list_data_connections')).items;
  // Anchor first registration to the existing market inventory. Never redirect existing readers.
  for (const type of ['ExecutionVenue', ...PAPER_TYPES]) {
    const connection = connections.find(c => c.name === 'domain.' + type);
    if (!connection && type !== 'ExecutionVenue') continue;
    check(connection?.kind === 'postgres_readonly' && connection.syncMode === 'snapshot'
      && connection.datasource === type + 'Source' && connection.secretRef === secretRef
      && connection.config.host === target.host && connection.config.port === target.port
      && connection.config.database === target.database && connection.config.query === domainQueryFor(type),
    'Unexpected inventory connection for ' + type);
  }
  const pipelines = (await client.service('list_pipelines')).items;
  for (const type of PAPER_TYPES) {
    const name = 'domain.' + type;
    const pipe = pipelines.find(p => p.name === name && p.version === '1.0.0');
    if (pipe) check(pipe.targetDatasource === type + 'Source' && pipe.definition.fullSyncBehavior === 'upsert'
      && equal(pipe.definition.inputs, [{ alias: 'rows', connectionName: name }]) && !pipe.definition.steps.length,
    'Unexpected paper pipeline ' + name);
  }
  const validation = await client.service('validate_action', { action: 'RelateDomainRecords', input: { domain: 'Trading' } });
  check(validation.valid, 'Trading relation validation failed');
}

async function inventoryRows(execSql, run) {
  const keys = Buffer.from(JSON.stringify(run.rows.map(({ kind, key }) => ({ kind, key })))).toString('base64');
  const rows = JSON.parse(await execSql(`SELECT COALESCE(json_agg(r),'[]')::text FROM (
    SELECT kind, key, domain, source_name, properties FROM sources.records
    JOIN jsonb_to_recordset(convert_from(decode('${keys}', 'base64'), 'UTF8')::jsonb)
    AS wanted(kind text, key text) USING (kind, key)) r`));
  for (const row of rows) {
    const expected = run.rows.find(r => r.kind === row.kind && r.key === row.key);
    check(row.domain === run.domain && row.source_name === run.sourceName && equal(row.properties, expected?.properties),
      'Inventory checkpoint conflict ' + row.key);
  }
  return new Set(rows.map(r => r.key));
}

async function inspect(client, rows, builds) {
  let found = 0, links = 0;
  for (const { kind, key, properties } of rows) {
    const where = { [local.object(kind).primaryKey]: key };
    const { items } = await client.query({ type: kind, where });
    if (!items.length && !builds) continue;
    const object = items[0];
    check(items.length === 1 && object.ref.id === key && equal(properties, object.properties), 'Paper object mismatch ' + key);
    const lineage = await client.service('trace_object_lineage', { object: object.ref });
    const build = builds?.find(b => b.type === kind);
    check(lineage.records.some(r => r.pipelineName === 'domain.' + kind && r.outcome === 'emitted'
      && (!builds || (build && r.buildId === build.buildId && r.inputSnapshotId === build.snapshotId))),
    'Missing paper lineage ' + key);
    found++;
    for (const edge of relations.filter(r => r.type === kind)) {
      const parents = await client.linked(object.ref, edge.name, edge.to);
      if (!parents.length && !builds) continue;
      check(parents.length === 1 && parents[0].ref.id === properties[edge.key], 'Paper link mismatch ' + key);
      links++;
    }
  }
  return { found, links };
}

export async function syncPaper({ dir, apply = false, client, execSql, inventoryTarget, readerProfile }) {
  const { Trading: secretRef } = readerRefs(readerProfile);
  const summary = verifyPaperMarket(dir);
  const manifest = paperManifest(summary);
  const run = collectDomain('Trading', manifest);
  validateDomainRows(run.rows, 'Trading');
  check(!run.complete && equal(run.inputs.map(i => i.name), PAPER_TYPES) && run.inputs.every(i => i.status === 'ok')
    && run.rows.every(r => PAPER_TYPES.includes(r.kind) && r.key.startsWith('src:paper:') && r.key.includes(summary.evidenceDigest))
    && run.rows.length === Object.values(manifest.records).flat().length, 'Incomplete paper checkpoint');
  const result = { version: local.document.version, records: run.rows.length, session: manifest.records.PaperSession[0] };
  if (!apply) return { mode: 'dry-run', ...result };

  await preflight(client, inventoryTarget, secretRef);
  const existing = await inventoryRows(execSql, run);
  const prior = await inspect(client, run.rows);
  const missing = run.rows.filter(r => !existing.has(r.key));
  if (!missing.length && prior.found === run.rows.length && prior.links === run.rows.length - 1) {
    return { mode: 'reused', ...result, ...prior };
  }
  const inventory = missing.length ? await writeDomainSyncRun(execSql, { ...run, rows: missing }) : null;
  check((await inventoryRows(execSql, run)).size === run.rows.length, 'Incomplete paper inventory');
  const { pipelines } = await syncDomainsToFoundry({
    operatorClient: client, domains: ['Trading'], observedAt: run.at,
    connectionOptions: { host: inventoryTarget.host, port: inventoryTarget.port, database: inventoryTarget.database,
      types: PAPER_TYPES, secretRef },
  });
  check(pipelines.length === PAPER_TYPES.length && pipelines.every(b => b.buildId && b.snapshotId),
    'Incomplete paper builds');
  const readback = await inspect(client, run.rows, pipelines);
  check(readback.links === run.rows.length - 1, 'Incomplete paper links');
  return { mode: 'applied', ...result, ...readback, inventory, pipelines };
}
