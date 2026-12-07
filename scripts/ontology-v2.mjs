#!/usr/bin/env node
// V2 operator CLI: inspect untouched data windows, register studies, claim/withdraw holdouts,
// declare exposures, and review what has been found about a hypothesis against MondayV2.
import { fileURLToPath } from 'node:url';
import {
  applyTargetOption, createTargetDefaults, resolveFoundryClient, UNIFIED_TARGET_USAGE,
} from '../solution-v2/integrations/foundry-target.mjs';

export const USAGE = `npm run -s ontology:v2 -- [options] <command>

  window   <dataset> <first> <last>                                   inspect exposed, claimed, and untouched intervals
  study    <id> <question...>                                         create a Study in Proposed state
  claim    <study> <split-id> <dataset> <first> <last>                reserve an untouched holdout ValidationSplit
  withdraw <split-id>                                                 release an active, unexposed holdout claim
  look     <study> <exposure-id> <dataset-version> <first> <last> <purpose>
                                                                      declare a DataExposureRecord before looking
           purposes: development walk_forward_oos out_of_sample holdout_scored diagnostic
  tried    <hypothesis-id>                                            list Findings recorded for a Hypothesis

Options:
${UNIFIED_TARGET_USAGE}
  --env-project <name>      Compose project (default: MONDAY_PROJECT or monday-foundry-v2)
  --port <number>           Foundry loopback port (default: MONDAY_PORT or 3312)
  --principal <name>        override V2 Foundry principal
  --dataset-version <id>    optional DatasetVersion snapshot id for claim
  --statement <text>        optional claim statement for claim
  --reason <text>           optional reason for withdraw
  --split <split-id>        ValidationSplit id for holdout_scored look
  --owner <name>            Study owner (default: principal)

A refusal exits with status 1: do not look.`;

const DAY_RE = /^\d{4}-\d{2}-\d{2}$/;
const HOLDOUT_PURPOSE_RE = /^(?:holdout_scored|sealed_holdout|holdout)$/i;

export function normalizeBoundary(value, isEnd) {
  if (DAY_RE.test(value)) return `${value}T${isEnd ? '23:59:59.999Z' : '00:00:00.000Z'}`;
  return value;
}

export function parseOntologyV2Args(argv, env = process.env) {
  const options = {
    ...createTargetDefaults(env),
    principal: undefined,
    datasetVersion: undefined,
    statement: undefined,
    reason: undefined,
    split: undefined,
    owner: undefined,
    help: false,
    command: undefined,
    args: [],
  };

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    const next = () => {
      if (i + 1 >= argv.length) throw new Error(`Missing value for ${arg}`);
      return argv[++i];
    };
    if (applyTargetOption(arg, next, options)) continue;
    switch (arg) {
      case '-h': case '--help': options.help = true; break;
      case '--env-project': options.project = next(); break;
      case '--port': options.port = Number(next()); break;
      case '--principal': options.principal = next(); break;
      case '--dataset-version': options.datasetVersion = next(); break;
      case '--statement': options.statement = next(); break;
      case '--reason': options.reason = next(); break;
      case '--split': options.split = next(); break;
      case '--owner': options.owner = next(); break;
      default:
        if (!options.command && arg.startsWith('-')) throw new Error(`Unknown option: ${arg}`);
        if (!options.command) options.command = arg;
        else options.args.push(arg);
        break;
    }
  }
  return options;
}

export async function runOntologyV2Command(opts, { getClient, now = () => new Date().toISOString() } = {}) {
  const { command, args } = opts;
  const clientFor = async defaultPrincipal => getClient(opts.principal ?? defaultPrincipal);
  const need = count => {
    if (args.length < count) {
      const err = new Error(USAGE);
      err.exitCode = 2;
      throw err;
    }
  };

  switch (command) {
    case 'window': {
      need(3);
      const [datasetId, rangeFrom, rangeTo] = args;
      const client = await clientFor('research-agent');
      const report = await client.call('InspectDataWindow', {
        dataset: { type: 'Dataset', id: datasetId },
        rangeFrom,
        rangeTo,
      });
      return { output: JSON.stringify(report, null, 2), exitCode: report.untouched ? 0 : 1, report };
    }
    case 'study': {
      need(2);
      const [studyId, ...question] = args;
      const principal = opts.principal ?? 'research-agent';
      const client = await getClient(principal);
      await client.apply('CreateStudy', {
        studyId,
        title: studyId,
        problem: question.join(' '),
        owner: opts.owner ?? principal,
      });
      return { output: `registered ${studyId}`, exitCode: 0 };
    }
    case 'claim': {
      need(5);
      const [studyId, splitId, datasetId, rangeFrom, rangeTo] = args;
      const client = await clientFor('research-agent');
      await client.apply('ClaimHoldout', {
        splitId,
        title: splitId,
        study: { type: 'Study', id: studyId },
        dataset: { type: 'Dataset', id: datasetId },
        ...(opts.datasetVersion ? { datasetVersionRef: opts.datasetVersion } : {}),
        rangeFrom,
        rangeTo,
        statement: opts.statement ?? `${datasetId} ${rangeFrom}..${rangeTo} is untouched`,
      });
      return { output: `${studyId} holds ${datasetId} ${rangeFrom}..${rangeTo} (${splitId})`, exitCode: 0 };
    }
    case 'withdraw': {
      need(1);
      const [splitId] = args;
      const client = await clientFor('research-agent');
      await client.apply('WithdrawHoldoutClaim', {
        split: { type: 'ValidationSplit', id: splitId },
        ...(opts.reason ? { reason: opts.reason } : {}),
      });
      return { output: `withdrew ${splitId}`, exitCode: 0 };
    }
    case 'look': {
      need(6);
      const [studyId, exposureId, datasetVersionId, first, last, purpose] = args;
      const defaultPrincipal = HOLDOUT_PURPOSE_RE.test(purpose) ? 'independent-evaluator' : 'research-agent';
      const principal = opts.principal ?? defaultPrincipal;
      const client = await getClient(principal);
      await client.apply('RecordDataExposure', {
        exposureId,
        title: exposureId,
        principalRef: principal,
        studyRef: studyId,
        datasetVersion: { type: 'DatasetVersion', id: datasetVersionId },
        ...(opts.split ? { splitRef: opts.split } : {}),
        rangeFrom: normalizeBoundary(first, false),
        rangeTo: normalizeBoundary(last, true),
        purpose,
        exposedAt: now(),
      });
      return { output: `declared: ${studyId} looks at ${datasetVersionId} ${first}..${last} as ${purpose}`, exitCode: 0 };
    }
    case 'tried': {
      need(1);
      const [hypothesisId] = args;
      const reader = await clientFor('operator');
      const findings = await reader.linked({ type: 'Hypothesis', id: hypothesisId }, 'findings', 'Finding');
      const lines = [];
      for (const finding of findings) {
        const p = finding.properties;
        const marks = (p.markings ?? []).join(',') || 'unmarked';
        lines.push(`${String(p.verdict ?? '').padEnd(13)} [${marks}] study=${p.studyRef ?? '?'} (${finding.ref.id})\n  ${p.statement}`);
      }
      return { output: lines.join('\n'), exitCode: 0, findings };
    }
    default: {
      return { output: USAGE, exitCode: command ? 2 : 0 };
    }
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const opts = parseOntologyV2Args(process.argv.slice(2));
    if (opts.help || !opts.command) {
      console.log(USAGE);
      process.exit(0);
    }
    const result = await runOntologyV2Command(opts, { getClient: principal => resolveFoundryClient(opts, principal) });
    if (result.output) console.log(result.output);
    if (result.exitCode) process.exitCode = result.exitCode;
  } catch (error) {
    if (error.exitCode === 2) {
      console.error(error.message);
      process.exitCode = 2;
    } else {
      console.error(error.status ? `refused (${error.status}): ${error.body?.error ?? error.message}` : error.message);
      process.exitCode = 1;
    }
  }
}
