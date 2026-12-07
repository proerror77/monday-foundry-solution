// Workstation discovery orchestrator: runs allowlisted read-only CLIs (or deterministic fixture responses),
// writes normalized runs and rows into Postgres `inventory`, and triggers Foundry snapshot/pipeline sync.
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { ALIYUN, ALIYUN_ALLOWED_INSTANCE_NAMES, ALIYUN_DEFAULT_REGIONS, discoverAliyun } from './aliyun.mjs';
import { runner } from './cli.mjs';
import { COLAB, discoverColab } from './colab.mjs';
import { GCLOUD, discoverGcp } from './gcp.mjs';
import { inventoryWriter, validateCatalogueRows, writeDiscoveryRun } from './inventory.mjs';
import { merged } from './rows.mjs';
import { syncCatalogueToFoundry } from './sync.mjs';

/** Creates a deterministic `exec` adapter backed by a fixture's command-to-output map. */
export function fixtureExec(responses = {}) {
  return async (program, args) => {
    const command = [program, ...args].join(' ');
    const bare = args.join(' ');
    const normalized = args.map(arg => arg.startsWith('--config=') ? '--config={config}' : arg).join(' ');
    const entry = responses[command] ?? responses[bare] ?? responses[`${program} ${normalized}`] ?? responses[normalized];
    if (!entry) {
      return { exitCode: 1, stdout: '', stderr: `No fixture response for: ${command}` };
    }
    const stdout = typeof entry.stdout === 'string' ? entry.stdout
      : entry.json !== undefined ? JSON.stringify(entry.json) : '';
    return {
      exitCode: entry.exitCode ?? 0,
      stdout,
      stderr: entry.stderr ?? '',
    };
  };
}

/** Runs GCP discovery across one or more projects, merging rows into one provider run. */
export async function runGcpDiscovery({ projects = [], regions = [], at, exec } = {}) {
  if (!projects.length) throw new Error('GCP discovery requires at least one --project');
  const run = runner(GCLOUD.program, GCLOUD.read, exec ? { exec } : {});
  const results = [];
  for (const project of projects) {
    results.push(await discoverGcp({ run, project, regions, at }));
  }
  if (results.length === 1) return results[0];
  return {
    provider: 'gcp',
    scope: `gcp projects ${projects.join(', ')}`,
    adapter: results[0].adapter,
    at: results[0].at,
    rows: merged(results.flatMap(r => r.rows)),
    commands: results.flatMap(r => r.commands),
    complete: results.every(r => r.complete),
    versionCheck: results[0].versionCheck,
    warnings: [...new Set(results.flatMap(r => r.warnings ?? []))],
  };
}

/** Runs Colab discovery using an isolated config path so operator sessions are never modified. */
export async function runColabDiscovery({ config, at, exec } = {}) {
  let tempDir;
  const configPath = config ?? (() => {
    tempDir = mkdtempSync(join(tmpdir(), 'monday-colab-discovery-'));
    return join(tempDir, 'config.json');
  })();
  try {
    const run = runner(COLAB.program, COLAB.read, exec ? { exec } : {});
    return await discoverColab({ run, config: configPath, at });
  } finally {
    if (tempDir) rmSync(tempDir, { recursive: true, force: true });
  }
}

/** Runs read-only Aliyun ECS discovery strictly scoped to allowlisted instances (never shell). */
export async function runAliyunDiscovery({
  regions = ALIYUN_DEFAULT_REGIONS,
  instanceNames = ALIYUN_ALLOWED_INSTANCE_NAMES,
  at,
  exec,
} = {}) {
  const run = runner(ALIYUN.program, ALIYUN.read, exec ? { exec } : {});
  return discoverAliyun({ run, regions, instanceNames, at });
}

/**
 * Runs discovery for the selected providers, optionally writes runs into Postgres `inventory`,
 * and optionally syncs Postgres `inventory` into Foundry and relates provider resources.
 */
export async function discoverAndSync({
  env,
  providers = ['gcp', 'colab'],
  projects = [],
  regions = [],
  aliyunRegions = [],
  aliyunInstanceNames = ALIYUN_ALLOWED_INSTANCE_NAMES,
  colabConfig,
  fixture,
  at = fixture?.at ?? new Date().toISOString(),
  dryRun = false,
  inventoryOnly = false,
  syncOnly = false,
  execSql,
  operatorClient,
  runnerClient,
  connectionOptions,
} = {}) {
  const runs = [];
  if (!syncOnly) {
    for (const provider of providers) {
      if (provider === 'gcp') {
        const gcpFixture = fixture?.gcp;
        const targetProjects = projects.length ? projects : (gcpFixture?.projects ?? []);
        const targetRegions = regions.length ? regions : (gcpFixture?.regions ?? []);
        const run = await runGcpDiscovery({
          projects: targetProjects,
          regions: targetRegions,
          at,
          exec: gcpFixture ? fixtureExec(gcpFixture.responses) : undefined,
        });
        validateCatalogueRows(run.rows, 'gcp');
        runs.push(run);
      } else if (provider === 'colab') {
        const colabFixture = fixture?.colab;
        const run = await runColabDiscovery({
          config: colabConfig ?? colabFixture?.config,
          at,
          exec: colabFixture ? fixtureExec(colabFixture.responses) : undefined,
        });
        validateCatalogueRows(run.rows, 'colab');
        runs.push(run);
      } else if (provider === 'aliyun') {
        const aliyunFixture = fixture?.aliyun;
        const targetRegions = aliyunRegions.length ? aliyunRegions : (aliyunFixture?.regions ?? ALIYUN_DEFAULT_REGIONS);
        const targetInstances = aliyunFixture?.instanceNames ?? aliyunInstanceNames;
        const run = await runAliyunDiscovery({
          regions: targetRegions,
          instanceNames: targetInstances,
          at,
          exec: aliyunFixture ? fixtureExec(aliyunFixture.responses) : undefined,
        });
        validateCatalogueRows(run.rows, 'aliyun');
        runs.push(run);
      } else {
        throw new Error(`Unknown provider: ${provider}`);
      }
    }
  }

  if (dryRun) {
    return {
      mode: 'dry-run',
      at,
      runs: runs.map(({ provider, scope, adapter, complete, rows, commands, versionCheck, warnings }) => ({
        provider, scope, adapter, complete, rowCount: rows.length,
        kinds: Object.fromEntries([...new Set(rows.map(r => r.kind))].sort().map(k => [k, rows.filter(r => r.kind === k).length])),
        ...(versionCheck ? { versionCheck } : {}),
        ...(warnings?.length ? { warnings } : {}),
        commands,
      })),
    };
  }

  const writer = execSql ?? (env ? inventoryWriter(env) : undefined);
  const recorded = [];
  if (!syncOnly) {
    if (!writer) throw new Error('An environment or inventory SQL executor is required');
    for (const run of runs) {
      recorded.push(await writeDiscoveryRun(writer, run));
    }
  }

  if (inventoryOnly) {
    return { mode: 'inventory-only', at, recorded };
  }

  const operator = operatorClient ?? (env ? await env.client('operator') : undefined);
  if (!operator) throw new Error('An environment or Foundry operator client is required');
  const syncRunner = runnerClient ?? (env ? await env.client('infrastructure-agent') : operator);
  const sync = await syncCatalogueToFoundry({
    operatorClient: operator,
    runnerClient: syncRunner,
    providers: syncOnly ? providers : runs.map(r => r.provider),
    observedAt: at,
    connectionOptions,
  });

  return { mode: syncOnly ? 'sync-only' : 'discover-and-sync', at, recorded, sync };
}
