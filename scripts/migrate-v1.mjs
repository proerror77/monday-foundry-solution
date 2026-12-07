#!/usr/bin/env node
// Executable V1 -> V2 ledger migration & rollback rehearsal CLI.
// Never mutates the live local V1 stack (`monday-foundry-local`, port 3310) unless explicitly authorized.
// Supports targeting either a unified MDN Foundry endpoint (`--foundry-url`, `--org`, `--ontology`, `--token-file`)
// or local Compose stacks (`--v1-project`, `--v1-port`, `--v2-project`, `--v2-port`).
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { environment } from './environment.mjs';
import {
  applyTargetOption, createTargetDefaults, resolveFoundryClient, UNIFIED_TARGET_USAGE,
} from '../solution-v2/integrations/foundry-target.mjs';
import {
  applyV1Migration, diffMigrationPlan, exportV1Ledger, planV1ToV2Migration,
  rehearseBackupRollback, verifyV1ExportIntegrity, verifyV1ToV2Migration,
} from '../solution-v2/migrations/v1.mjs';

const PROTECTED_PROJECTS = new Set(['monday-foundry-local']);

const usage = `npm run migrate:v1 -- <command> [options]

Commands:
  export        Read V1 ledger, verify cryptographic SHA-256 snapshot (and optional backup), write JSON
  plan          Transform a V1 export JSON into a deterministic lossless V2 migration plan (offline)
  dry-run       Compare a V1 export / plan against a target V2 environment without writing
  apply         Idempotently migrate a V1 export into a target V2 environment
  verify        Verify 100% count, SHA-256 digest, marking, link and Machinery StudyStateLog parity on V2
  rollback      Rehearse verified backup + clean restore rollback against an isolated V1 environment

Options:
${UNIFIED_TARGET_USAGE}
  --research-token-file <path>  optional Bearer token file for research-agent isolation check on unified Foundry
  --evaluator-token-file <path> optional Bearer token file for independent-evaluator isolation check on unified Foundry
  --v1-project <name>      V1 Compose project (default: MONDAY_V1_PROJECT or monday-foundry-local)
  --v1-port <number>       V1 loopback port (default: MONDAY_V1_PORT or 3310)
  --v2-project <name>      V2 Compose project (default: MONDAY_V2_PROJECT or monday-foundry-v2)
  --v2-port <number>       V2 loopback port (default: MONDAY_V2_PORT or 3312)
  --in <file.json>         Input V1 export JSON file
  --out <file.json>        Output JSON file path (optional; always prints summary to stdout)
  --backup                 Take a proven pre-migration V1 backup during export
  --backup-file <file>     Existing proven backup .dump file for rollback
  --expected-export <file> Expected V1 export JSON to verify restored rollback state against
  --check-isolation        Also verify research-agent vs independent-evaluator marking isolation during verify
  --allow-live-v1          Explicitly unlock rollback against monday-foundry-local (blocked by default)`;

export function parseMigrateArgs(argv, env = process.env) {
  const [command, ...rest] = argv;
  const v2Project = env.MONDAY_V2_PROJECT ?? 'monday-foundry-v2';
  const v2Port = Number(env.MONDAY_V2_PORT ?? 3312);
  const options = {
    ...createTargetDefaults(env, { project: v2Project, port: v2Port }),
    command,
    v1Project: env.MONDAY_V1_PROJECT ?? 'monday-foundry-local',
    v1Port: Number(env.MONDAY_V1_PORT ?? 3310),
    v2Project,
    v2Port,
    researchTokenFile: env.FOUNDRY_RESEARCH_TOKEN_FILE || undefined,
    evaluatorTokenFile: env.FOUNDRY_EVALUATOR_TOKEN_FILE || undefined,
    inPath: undefined,
    outPath: undefined,
    backup: false,
    backupFile: undefined,
    expectedExport: undefined,
    checkIsolation: false,
    allowLiveV1: false,
    help: !command || command === '-h' || command === '--help',
  };
  for (let i = 0; i < rest.length; i += 1) {
    const arg = rest[i];
    const next = () => {
      if (i + 1 >= rest.length) throw new Error(`Missing value for ${arg}`);
      return rest[++i];
    };
    if (applyTargetOption(arg, next, options)) continue;
    switch (arg) {
      case '-h': case '--help': options.help = true; break;
      case '--v1-project': options.v1Project = next(); break;
      case '--v1-port': options.v1Port = Number(next()); break;
      case '--v2-project': options.v2Project = next(); options.project = options.v2Project; break;
      case '--v2-port': options.v2Port = Number(next()); options.port = options.v2Port; break;
      case '--research-token-file': options.researchTokenFile = next(); break;
      case '--evaluator-token-file': options.evaluatorTokenFile = next(); break;
      case '--in': options.inPath = next(); break;
      case '--out': options.outPath = next(); break;
      case '--backup': options.backup = true; break;
      case '--backup-file': options.backupFile = next(); break;
      case '--expected-export': options.expectedExport = next(); break;
      case '--check-isolation': options.checkIsolation = true; break;
      case '--allow-live-v1': options.allowLiveV1 = true; break;
      default: throw new Error(`Unknown option: ${arg}`);
    }
  }
  return options;
}

const writeJson = (path, data) => {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, JSON.stringify(data, null, 2) + '\n', { mode: 0o600 });
};

async function targetV2Client(opts, principal = 'operator') {
  if (opts.foundryUrl) {
    const tokenFile = principal === 'research-agent' ? (opts.researchTokenFile ?? opts.tokenFile)
      : principal === 'independent-evaluator' ? (opts.evaluatorTokenFile ?? opts.tokenFile)
      : opts.tokenFile;
    return resolveFoundryClient({ ...opts, tokenFile }, principal);
  }
  return environment(opts.v2Project, opts.v2Port).client(principal);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const opts = parseMigrateArgs(process.argv.slice(2));
    if (opts.help) {
      console.log(usage);
      process.exit(0);
    }

    const loadExport = () => {
      if (!opts.inPath) throw new Error(`${opts.command} requires --in <v1-export.json>`);
      const snapshot = JSON.parse(readFileSync(opts.inPath, 'utf8'));
      verifyV1ExportIntegrity(snapshot);
      return snapshot;
    };

    let result;
    switch (opts.command) {
      case 'export': {
        const v1Env = environment(opts.v1Project, opts.v1Port);
        const backupMeta = opts.backup ? await v1Env.backup() : undefined;
        const v1Client = await v1Env.client('operator');
        const snapshot = await exportV1Ledger(v1Client, { sourceProject: opts.v1Project, backup: backupMeta });
        if (opts.outPath) writeJson(opts.outPath, snapshot);
        result = {
          command: 'export',
          sourceProject: opts.v1Project,
          manifestDigest: snapshot.manifestDigest,
          counts: snapshot.counts,
          backup: backupMeta ?? null,
          outPath: opts.outPath ?? null,
        };
        break;
      }
      case 'plan': {
        const snapshot = loadExport();
        const plan = planV1ToV2Migration(snapshot);
        if (opts.outPath) writeJson(opts.outPath, plan);
        result = {
          command: 'plan',
          manifestDigest: plan.manifestDigest,
          planDigest: plan.planDigest,
          v1Counts: plan.v1Counts,
          v2Counts: plan.v2Counts,
          totalObjects: plan.totalObjects,
          totalLinks: plan.totalLinks,
          outPath: opts.outPath ?? null,
        };
        break;
      }
      case 'dry-run': {
        const snapshot = loadExport();
        const plan = planV1ToV2Migration(snapshot);
        const v2Client = await targetV2Client(opts, 'operator');
        result = { command: 'dry-run', ...(await diffMigrationPlan(v2Client, plan)) };
        break;
      }
      case 'apply': {
        const snapshot = loadExport();
        const plan = planV1ToV2Migration(snapshot);
        const v2Client = await targetV2Client(opts, 'operator');
        result = { command: 'apply', ...(await applyV1Migration(v2Client, plan, { dryRun: false })) };
        break;
      }
      case 'verify': {
        const snapshot = loadExport();
        const plan = planV1ToV2Migration(snapshot);
        const v2Client = await targetV2Client(opts, 'operator');
        const isolation = opts.checkIsolation
          ? {
            researchClient: await targetV2Client(opts, 'research-agent'),
            evaluatorClient: await targetV2Client(opts, 'independent-evaluator'),
          }
          : {};
        result = { command: 'verify', ...(await verifyV1ToV2Migration(v2Client, snapshot, plan, isolation)) };
        if (!result.ok) process.exitCode = 1;
        break;
      }
      case 'rollback': {
        if (PROTECTED_PROJECTS.has(opts.v1Project) && !opts.allowLiveV1) {
          throw new Error(`Refusing rollback against protected live V1 project "${opts.v1Project}" without --allow-live-v1`);
        }
        let expectedSnapshot;
        if (opts.expectedExport) {
          expectedSnapshot = JSON.parse(readFileSync(opts.expectedExport, 'utf8'));
          verifyV1ExportIntegrity(expectedSnapshot);
        }
        const v1Env = environment(opts.v1Project, opts.v1Port);
        result = { command: 'rollback', ...(await rehearseBackupRollback(v1Env, { backupFile: opts.backupFile, expectedSnapshot })) };
        break;
      }
      default:
        throw new Error(`Unknown command: ${opts.command}\n\n${usage}`);
    }
    console.log(JSON.stringify(result, null, 2));
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  }
}
