#!/usr/bin/env node
// Syncs verified sub-second NBA shock tape summaries into MondayV3 OAG (`Study` + optional
// falsification `LearningDirective`). Strictly read-only/governance-only.
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { syncShockTapeToMondayV3 } from '../research-pipeline/paper_engine/nba_shock_oag_sync.mjs';

export const USAGE = `node scripts/sync-nba-shock-oag.mjs --tape <shock_events.jsonl> [options]

Verifies the RFC-8785 JCS SHA-256 hash chain of shock_events.jsonl, summarizes fresh-quote
+5s..+180s markout & overshoot-block statistics, and idempotently syncs the discovery Study
into MondayV3 OAG.

Options:
  --tape <path>                      Path to shock_events.jsonl (required)
  --dry-run                          Verify & print summary without writing to Foundry
  --auto-emit-falsification-directive Emit LearningDirective if >=20 actionable snipes prove negative +180s markout
  --foundry-url <url>                MDN Foundry base URL (default: http://127.0.0.1:4780)
  --token-file <path>                File containing Foundry operator bearer token
  --org <id>                         Foundry organization ID (default: monday)
  --ontology <id>                    Foundry ontology ID (default: MondayV3)
  -h, --help                         Show this help message`;

export function parseArgs(argv = process.argv.slice(2), env = process.env) {
  const opts = {
    tapePath: '',
    dryRun: false,
    autoEmitFalsificationDirective: false,
    foundryUrl: env.MONDAY_FOUNDRY_URL || 'http://127.0.0.1:4780',
    tokenFile: env.FOUNDRY_TOKEN_FILE || '',
    org: env.FOUNDRY_ORG || 'monday',
    ontology: env.FOUNDRY_ONTOLOGY || 'MondayV3',
    help: false,
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    const next = () => {
      if (i + 1 >= argv.length) throw new Error(`Missing value for ${arg}`);
      return argv[++i];
    };
    switch (arg) {
      case '-h':
      case '--help':
        opts.help = true;
        break;
      case '--tape':
        opts.tapePath = next();
        break;
      case '--dry-run':
        opts.dryRun = true;
        break;
      case '--auto-emit-falsification-directive':
        opts.autoEmitFalsificationDirective = true;
        break;
      case '--foundry-url':
        opts.foundryUrl = next();
        break;
      case '--token-file':
        opts.tokenFile = next();
        break;
      case '--org':
        opts.org = next();
        break;
      case '--ontology':
        opts.ontology = next();
        break;
      default:
        throw new Error(`Unknown option: ${arg}`);
    }
  }
  return opts;
}

export async function main(argv = process.argv.slice(2)) {
  const opts = parseArgs(argv, process.env);
  if (opts.help) {
    console.log(USAGE);
    return;
  }
  if (!opts.tapePath) {
    throw new Error('--tape <shock_events.jsonl> is required');
  }
  let token = '';
  if (!opts.dryRun) {
    token = opts.tokenFile
      ? readFileSync(opts.tokenFile, 'utf8').trim()
      : execFileSync(process.env.MONDAY_MINT_TOKEN_BIN || '/usr/local/bin/monday-mint-token', ['operator', '15m'], { encoding: 'utf8' }).trim();
  }
  const result = await syncShockTapeToMondayV3({ ...opts, token });
  console.log(JSON.stringify(result, null, 2));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((err) => {
    console.error(err instanceof Error ? err.stack || err.message : String(err));
    process.exit(1);
  });
}
