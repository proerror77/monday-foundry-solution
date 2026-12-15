// Project public evidence through the existing five sources. Governance Actions own only chain references and quality decisions.
import { readFileSync } from 'node:fs';
import { isDeepStrictEqual as equal } from 'node:util';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document } from '../ontology/index.mjs';
import { DOMAIN_SOURCES } from '../resources/domains.mjs';
import { readerRefs } from './reader-profile.mjs';
import { collectDomain, sha256Text } from './domain-collectors.mjs';
import { validateDomainRows, writeDomainSyncRun } from './domain-store.mjs';
import { domainQueryFor, verifyNoGovernanceOverwrite } from './domain-sync.mjs';
import { marketChains as chains, verifyMarketSnapshot } from './market-reception.mjs';
import { waitForIndexTransactions } from './sync.mjs';

const local = new Ontology(document);
const domains = ['Trading', 'Data'];
const types = ['ExecutionVenue', 'Instrument', 'DataSource', 'Dataset', 'DatasetVersion'];

function check(value, message) {
  if (!value) throw new Error(message);
}

function readMarket(dir) {
  const entries = verifyMarketSnapshot(dir);
  const runs = domains.map(domain => {
    const bytes = readFileSync(entries[domain].path);
    check(sha256Text(bytes) === entries[domain].sha256, 'Market manifest changed');
    const manifest = JSON.parse(bytes);
    const run = collectDomain(domain, manifest);
    validateDomainRows(run.rows, domain);
    check(!run.complete && run.scope.startsWith('market:') && run.inputs.every(input => input.status === 'ok')
      && run.rows.length === entries[domain].recordCount
      && run.rows.every(row => types.includes(row.kind) && row.key.startsWith('src:market:')), 'Unexpected market source');
    return run;
  });
  const rows = runs.flatMap(run => run.rows);
  const of = kind => rows.filter(row => row.kind === kind).map(row => row.properties);
  const versions = of('DatasetVersion');
  check(versions.length && types.every(type => of(type).length === versions.length), 'Incomplete market graph');
  const pools = new Set(of('Instrument').filter(i => i.marketMechanism === 'amm').map(i => i.venueRef));
  const chainIds = [...new Set(of('ExecutionVenue').filter(v => pools.has(v.venueId)).map(v => v.chainId))];
  const observed = new Map();
  for (const version of versions) {
    const dataset = of('Dataset').find(item => item.datasetId === version.datasetRef);
    const { instrumentId } = JSON.parse(version.lineage);
    for (const key of [dataset.venue, instrumentId, dataset.dataSourceRef, dataset.datasetId]) {
      observed.set(key, Date.parse(version.asOf));
    }
  }
  return { runs, rows, versions, chainIds, observed };
}

async function lookup(client, type, id) {
  const where = { [local.object(type).primaryKey]: id };
  return (await client.query({ type, where })).items[0];
}

async function linked(client, ref, link, type, id) {
  const objects = await client.linked(ref, link, type);
  check(objects.length === 1 && objects[0].ref.id === id, 'Missing or conflicting ' + link + ' for ' + ref.id);
}

async function validate(client, action, input) {
  const result = await client.service('validate_action', { action, input });
  check(result.valid === true, 'Validation refused ' + action);
}

async function preflight(client, runs, inventoryTarget, readers) {
  check(client.organization === 'monday' && client.ontology === 'MondayV2', 'Unexpected market target');
  const live = new Ontology(await client.service('raw_definition'));
  // Only known installations can project a subset of the local metadata.
  check(live.digest === local.digest || live.digest === '890a595103e374e1d843a580188bdfb12c5acdca21ebd05fca826c112a104158'
    || live.digest === 'd06aabafbdb58e204b1e9a247567363ae00aee68055bd2ae45045ccfa0a69d48'
    || live.digest === '8c2d73ff34a3ea588a31a534c5ce308be8418c814476386b39824bc57d3420f6',
    'Unexpected MondayV2 schema');
  for (const { kind, key, properties } of runs.flatMap(run => run.rows)) {
    const fields = live.object(kind).properties;
    const projected = Object.entries(properties).filter(([field]) => Object.hasOwn(fields, field));
    live.parseObject({ type: kind, id: key }, Object.fromEntries(projected));
  }
  const connections = (await client.service('list_data_connections')).items;
  const pipelines = (await client.service('list_pipelines')).items;
  const selected = types.map(type => {
    const name = 'domain.' + type;
    const connection = connections.find(item => item.name === name);
    const pipe = pipelines.find(item => item.name === name && item.version === '1.0.0');
    check(connection?.kind === 'postgres_readonly' && connection.syncMode === 'snapshot' && connection.datasource === type + 'Source'
      && inventoryTarget && connection.config.host === inventoryTarget.host
      && connection.config.port === inventoryTarget.port && connection.config.database === inventoryTarget.database
      && connection.secretRef === readers[DOMAIN_SOURCES[type].domain] && connection.config.query === domainQueryFor(type)
      && pipe?.targetDatasource === connection.datasource && pipe.definition.fullSyncBehavior === 'upsert'
      && equal(pipe.definition.inputs, [{ alias: 'rows', connectionName: name }]) && pipe.definition.steps.length === 0,
    'Unexpected market pipeline ' + name);
    return pipe;
  });
  await verifyNoGovernanceOverwrite(client, runs);
  for (const domain of domains) await validate(client, 'RelateDomainRecords', { domain });
  return { live, selected };
}

async function inventoryRows(execSql, rows) {
  const keys = Buffer.from(JSON.stringify(rows.map(({ kind, key }) => ({ kind, key })))).toString('base64');
  return JSON.parse(await execSql(`SELECT COALESCE(json_agg(r),'[]')::text FROM (
    SELECT kind, key, properties, observed_at FROM sources.records
    JOIN jsonb_to_recordset(convert_from(decode('${keys}', 'base64'), 'UTF8')::jsonb)
    AS wanted(kind text, key text) USING (kind, key)) r`));
}

async function project(client, pipeline, observedAt) {
  const snapshot = await client.service('capture_input_snapshot', { connectionName: pipeline.name, observedAt });
  check(snapshot.id, 'Missing input snapshot for ' + pipeline.name);
  const build = await client.service('run_pipeline', {
    pipelineId: pipeline.id, inputSnapshots: { rows: snapshot.id }, mode: 'full', observedAt,
  });
  check(build.id && build.state === 'succeeded' && build.quarantinedRows === 0, 'Unverified build ' + pipeline.name + ' ' + build.id);
  await waitForIndexTransactions(client, build.indexTxIds ?? []);
  return { name: pipeline.name, snapshotId: snapshot.id, buildId: build.id, emittedRows: build.emittedRows };
}

async function readback(client, live, rows, pipelines) {
  const omitted = new Set();
  for (const { kind, key, properties } of rows) {
    const object = await lookup(client, kind, key);
    check(object?.ref.id === key, 'Missing ' + key);
    for (const [field, value] of Object.entries(properties)) {
      if (!Object.hasOwn(live.object(kind).properties, field)) {
        check(local.object(kind).properties[field]?.required === false, 'Missing required property ' + field);
        omitted.add(kind + '.' + field);
      } else check(equal(object.properties[field], value), 'Readback mismatch ' + key + '.' + field);
    }
    const lineage = await client.service('trace_object_lineage', { object: object.ref });
    const current = pipelines.find(p => p.name === 'domain.' + kind);
    check(lineage.records.some(r => r.pipelineName === current.name && r.outcome === 'emitted'
      && r.buildId === current.buildId && r.inputSnapshotId === current.snapshotId), 'Missing lineage for ' + key);
    if (kind === 'Instrument') await linked(client, object.ref, 'venue', 'ExecutionVenue', properties.venueRef);
    if (kind === 'Dataset') await linked(client, object.ref, 'dataSource', 'DataSource', properties.dataSourceRef);
  }
  return [...omitted].sort();
}

function decisions(chainIds, versions) {
  const actions = chainIds.map(chainId => {
    const input = { venueId: 'venue:chain:' + chainId, title: chains.get(chainId).title, kind: 'chain', status: 'unknown' };
    return { action: 'RegisterExecutionVenue', type: 'ExecutionVenue', chainId, id: input.venueId, input, expected: input };
  });
  for (const { hash, snapshotId } of versions) {
    // A passing report could authorize DataPreparation. A public sample never establishes continuous coverage.
    const properties = {
      reportId: 'quality:market:' + hash, title: 'Public market sample coverage',
      result: 'fail', completeness: 'Partial public sample. Continuous research coverage is unverified.',
      coverage: 'Evidence integrity and source lineage verified for this sample only.', reportRef: 'sha256:' + hash,
    };
    actions.push({
      action: 'RegisterDataQualityReport', type: 'DataQualityReport', id: properties.reportId,
      input: { ...properties, datasetVersion: { type: 'DatasetVersion', id: snapshotId } },
      expected: { ...properties, datasetVersionRef: snapshotId },
    });
  }
  return actions;
}

export async function syncMarket({ dir, apply = false, client, execSql, inventoryTarget, readerProfile }) {
  const readers = readerRefs(readerProfile);
  const { runs, rows, versions, chainIds, observed } = readMarket(dir);
  const decisionsToCheck = decisions(chainIds, versions);
  const summary = { records: rows.length, chainIds, snapshots: versions.map(v => v.snapshotId) };
  if (!apply) return { mode: 'dry-run', ...summary };
  const { live, selected } = await preflight(client, runs, inventoryTarget, readers);
  const previous = await inventoryRows(execSql, rows);
  const changed = rows.filter(row => {
    const prior = previous.find(x => x.kind === row.kind && x.key === row.key);
    if (!prior) return true;
    if (equal(prior.properties, row.properties)) return false;
    check(row.kind !== 'DatasetVersion', 'Immutable snapshot collision ' + row.key);
    check(observed.get(row.key) > Date.parse(prior.observed_at), 'Stale market metadata ' + row.key);
    return true;
  });
  for (const version of versions) {
    const prior = await lookup(client, 'DatasetVersion', version.snapshotId);
    check(!prior || equal(prior.properties, version), 'Immutable snapshot collision ' + version.snapshotId);
  }
  for (const decision of decisionsToCheck) {
    const prior = await lookup(client, decision.type, decision.id);
    if (decision.type === 'ExecutionVenue') {
      const { chainId } = decision;
      const fields = live.action(decision.action).parameters.properties;
      // Older chain registrations belong to governance. Reuse them without changing their fields.
      const typed = fields.chainId && fields.networkFamily;
      if (typed && (!prior || !equal(prior.properties, decision.expected))) {
        Object.assign(decision.input, { chainId, networkFamily: chains.get(chainId).family });
      } else decision.unprojected = ['chainId', 'networkFamily'];
    }
    check(!prior || equal(prior.properties, decision.expected), 'Governance key collision ' + decision.id);
    decision.reused = !!prior;
    if (!prior && decision.type === 'ExecutionVenue') await validate(client, decision.action, decision.input);
  }
  const inventory = [];
  for (const run of runs) {
    const updates = run.rows.filter(row => changed.includes(row));
    if (updates.length) inventory.push(await writeDomainSyncRun(execSql, { ...run, rows: updates }));
  }
  const stored = await inventoryRows(execSql, rows);
  check(rows.every(row => stored.some(s => s.kind === row.kind && s.key === row.key && equal(s.properties, row.properties))),
    'Market inventory readback mismatch');
  const pipelines = [];
  for (const pipeline of selected) pipelines.push(await project(client, pipeline, runs[0].at));
  for (const domain of domains) await client.apply('RelateDomainRecords', { domain });
  const unprojected = await readback(client, live, rows, pipelines);
  for (const { action, input, expected, type, id, reused } of decisionsToCheck) {
    if (!reused) {
      await validate(client, action, input);
      await client.apply(action, input);
    }
    const after = await lookup(client, type, id);
    check(equal(after?.properties, expected), 'Governance readback mismatch ' + id);
    if (type === 'DataQualityReport') await linked(client, after.ref, 'datasetVersion', 'DatasetVersion', expected.datasetVersionRef);
  }
  return {
    mode: 'applied', ...summary, version: live.document.version, inventory, pipelines, related: domains, unprojected,
    actions: decisionsToCheck.map(({ action, id, reused, unprojected }) => ({
      action, id, reused, ...(unprojected && { unprojected }),
    })),
  };
}
