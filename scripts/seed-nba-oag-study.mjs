#!/usr/bin/env node
// Idempotent MondayV3 OAG Research Seeder for NBA Prediction-Market LearningDirectives & Studies.
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { seedNbaOagResearch } from '../research-pipeline/paper_engine/nba_oag_research_sync.mjs';

export const USAGE = `npm run -s seed:nba-oag -- [options]

Idempotently seeds NBA prediction-market falsified LearningDirectives and outer-loop Studies
into MondayV3 OAG and verifies closure via InspectPredictionResearchDirectives.

Options:
  --dry-run                  Validate and print OAG payloads without writing to Foundry
  --report-json <path>       Optional python/nba_backtest JSON report to ingest with SHA-256 digest
  --foundry-url <url>        MDN Foundry base URL (default: http://127.0.0.1:4780)
  --token-file <path>        File containing Foundry operator bearer token
  --org <id>                 Foundry organization ID (default: monday)
  --ontology <id>            Foundry ontology ID (default: MondayV3)
  --at <iso-timestamp>       Override recordedAt timestamp for directives
  -h, --help                 Show this help message`;

export function parseArgs(argv = process.argv.slice(2), env = process.env) {
  const opts = {
    dryRun: false,
    reportPath: null,
    foundryUrl: env.MONDAY_FOUNDRY_URL || 'http://127.0.0.1:4780',
    tokenFile: env.FOUNDRY_TOKEN_FILE || '',
    org: env.FOUNDRY_ORG || 'monday',
    ontology: env.FOUNDRY_ONTOLOGY || 'MondayV3',
    recordedAt: undefined,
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
      case '--dry-run':
        opts.dryRun = true;
        break;
      case '--report-json':
        opts.reportPath = next();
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
      case '--at':
        opts.recordedAt = next();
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
  let token = '';
  if (!opts.dryRun) {
    token = opts.tokenFile
      ? readFileSync(opts.tokenFile, 'utf8').trim()
      : execFileSync(process.env.MONDAY_MINT_TOKEN_BIN || '/usr/local/bin/monday-mint-token', ['operator', '15m'], { encoding: 'utf8' }).trim();
  }
  const result = await seedNbaOagResearch({ ...opts, token });
  console.log(JSON.stringify(result, null, 2));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((err) => {
    console.error(err instanceof Error ? err.stack || err.message : String(err));
    process.exit(1);
  });
}
