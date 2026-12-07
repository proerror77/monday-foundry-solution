#!/usr/bin/env node
// Thin operator CLI wrapper for the 7 Colab §4.6 sandbox-compute operations:
// supports read-only CLI flag verification, fixture / dry-run verification, live execution with receipt
// preservation, offline receipt replay on transient Foundry errors, and posting verified ExecutionReceipts.
import { existsSync, lstatSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join, parse as parsePath } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  COLAB_COMPUTE_OPERATIONS, createColabComputeAdapter, recordColabReceiptInFoundry,
  validateColabInput, verifyColabCliCapabilities,
} from '../solution-v2/integrations/colab-compute.mjs';
import { fixtureExec } from '../solution-v2/integrations/discover.mjs';
import {
  applyTargetOption, createTargetDefaults, normalizeBaseUrl, resolveFoundryClient, UNIFIED_TARGET_USAGE,
} from '../solution-v2/integrations/foundry-target.mjs';

const OPERATIONAL_PROJECTS = new Set(['monday-foundry-v2', 'monday-foundry-local']);
const OPERATIONAL_PORTS = new Set([3310, 3312]);
const LOOPBACK_HOSTS = new Set(['127.0.0.1', 'localhost', '::1', '[::1]']);
const RECEIPT_ENVELOPE_FORMAT = 'monday-colab-receipt-v1';

export const USAGE = `npm run -s colab:compute -- <command> [options]

Commands:
  verify-cli                   read-only verification of local (or --fixture) colab CLI version and real flags
  replay-receipt               post a previously saved verified receipt JSON file to Foundry without calling Colab
  <operation>                  execute one of the 7 Colab §4.6 compute operations:
                               ${COLAB_COMPUTE_OPERATIONS.join(', ')}

Options:
  --input <json|path.json>     JSON object or path to JSON input payload (or saved receipt JSON for replay-receipt)
  --fixture <path.json>        deterministic test fixture with required { responses, input?, now? } (never calls live Colab)
  --allow-fixture-post         test-only opt-in permitting --fixture --post-receipt against an isolated non-operational target
  --dry-run                    validate input and run fixture or read-only CLI verification; never mutates live Colab or Foundry
  --post-receipt               post the verified ExecutionReceipt to Foundry via RecordExecutionReceipt
  --receipt-out <path>         save the verified receipt JSON envelope to <path> before posting to Foundry
  --replay-receipt <path>      shorthand for replay-receipt --input <path>
  --config <path>              isolated colab session config path (default: /tmp/monday-colab-sandbox.json)
  --artifact-dir <dir>         local directory for CollectArtifacts downloads (default: /tmp/monday-colab-artifacts)
  --sequence <int>             receipt sequence number when posting to Foundry (default: 1, or saved sequence on replay)
  --title <text>               optional receipt title when posting to Foundry
${UNIFIED_TARGET_USAGE}
  --env-project <name>         Foundry Compose project (default: MONDAY_PROJECT or monday-foundry-v2)
  --port <number>              Foundry loopback port (default: MONDAY_PORT or 3312)
  --principal <name>           Foundry principal for --post-receipt (default: infrastructure-agent)
  -h, --help                   show this help message`;

export function parseColabComputeArgs(argv, env = process.env) {
  const options = {
    ...createTargetDefaults(env),
    command: undefined,
    inputRaw: undefined,
    fixturePath: undefined,
    allowFixturePost: false,
    dryRun: false,
    postReceipt: false,
    receiptOut: undefined,
    replayReceiptPath: undefined,
    config: '/tmp/monday-colab-sandbox.json',
    artifactDir: '/tmp/monday-colab-artifacts',
    sequence: undefined,
    title: undefined,
    principal: 'infrastructure-agent',
    explicitTarget: {
      foundryUrl: Boolean(env.FOUNDRY_URL),
      org: Boolean(env.FOUNDRY_ORG),
      ontology: Boolean(env.FOUNDRY_ONTOLOGY),
      project: Boolean(env.MONDAY_PROJECT),
      port: Boolean(env.MONDAY_PORT),
      principal: false,
    },
    help: false,
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    const next = () => {
      if (i + 1 >= argv.length) throw new Error(`Missing value for ${arg}`);
      return argv[++i];
    };
    if (applyTargetOption(arg, next, options)) {
      if (arg === '--foundry-url') options.explicitTarget.foundryUrl = true;
      else if (arg === '--org') options.explicitTarget.org = true;
      else if (arg === '--ontology') options.explicitTarget.ontology = true;
      continue;
    }
    switch (arg) {
      case '-h': case '--help': options.help = true; break;
      case '--input': options.inputRaw = next(); break;
      case '--fixture': options.fixturePath = next(); break;
      case '--allow-fixture-post': options.allowFixturePost = true; break;
      case '--dry-run': options.dryRun = true; break;
      case '--post-receipt': options.postReceipt = true; break;
      case '--receipt-out': options.receiptOut = next(); break;
      case '--replay-receipt': options.replayReceiptPath = next(); break;
      case '--config': options.config = next(); break;
      case '--artifact-dir': options.artifactDir = next(); break;
      case '--sequence': options.sequence = Number(next()); break;
      case '--title': options.title = next(); break;
      case '--env-project': options.project = next(); options.explicitTarget.project = true; break;
      case '--port': options.port = Number(next()); options.explicitTarget.port = true; break;
      case '--principal': options.principal = next(); options.explicitTarget.principal = true; break;
      default:
        if (!options.command && !arg.startsWith('-')) options.command = arg;
        else throw new Error(`Unknown option: ${arg}`);
        break;
    }
  }
  if (!options.command && options.replayReceiptPath) {
    options.command = 'replay-receipt';
  }
  return options;
}

function loadInputJson(inputRaw, fallbackInput) {
  if (!inputRaw) return fallbackInput;
  const trimmed = inputRaw.trim();
  if (trimmed.startsWith('{')) return JSON.parse(trimmed);
  if (existsSync(trimmed)) return JSON.parse(readFileSync(trimmed, 'utf8'));
  throw new Error(`Input must be a JSON object or existing JSON file: ${trimmed}`);
}

function isIsolatedTestTarget(opts) {
  if (opts.foundryUrl) {
    try {
      const parsed = new URL(opts.foundryUrl);
      const port = parsed.port ? Number(parsed.port) : (parsed.protocol === 'https:' ? 443 : 80);
      return LOOPBACK_HOSTS.has(parsed.hostname.toLowerCase()) && !OPERATIONAL_PORTS.has(port);
    } catch {
      return false;
    }
  }
  return Boolean(opts.project)
    && !OPERATIONAL_PROJECTS.has(opts.project)
    && !OPERATIONAL_PORTS.has(Number(opts.port));
}

function assertFixturePostAllowed(opts, { hasInjectedClient }) {
  if (hasInjectedClient) return;
  if (!opts.allowFixturePost || !isIsolatedTestTarget(opts)) {
    throw new Error(
      'Refusing to post fixture-simulated or unprovenanced receipt to an operational Foundry target; '
      + 'use live --input without --fixture for operational records, or pass --allow-fixture-post against an isolated test target.',
    );
  }
}

function defaultReceiptFilePath(artifactDir, receiptId) {
  const safeName = String(receiptId).replace(/[^A-Za-z0-9._-]+/g, '_').slice(0, 160);
  return join(artifactDir, 'receipts', `${safeName}.json`);
}

function validateReceiptOutputPath(targetPath) {
  if (typeof targetPath !== 'string' || !targetPath.trim()) {
    throw new Error('Receipt output path must be a non-empty path');
  }
  if (existsSync(targetPath)) {
    const st = lstatSync(targetPath);
    if (st.isDirectory() || st.isSymbolicLink()) {
      throw new Error(`Invalid receipt output path (directory or symlink): ${targetPath}`);
    }
  }
  let cursor = dirname(targetPath);
  const root = parsePath(cursor).root;
  while (cursor && cursor !== root && cursor !== '.') {
    if (existsSync(cursor)) {
      const st = lstatSync(cursor);
      if (!st.isDirectory()) {
        throw new Error(`Invalid receipt output parent path (not a directory): ${cursor}`);
      }
      break;
    }
    const next = dirname(cursor);
    if (next === cursor) break;
    cursor = next;
  }
  mkdirSync(dirname(targetPath), { recursive: true });
}

function persistReceiptEnvelope(targetPath, envelope) {
  mkdirSync(dirname(targetPath), { recursive: true });
  writeFileSync(targetPath, JSON.stringify(envelope, null, 2) + '\n', { mode: 0o600 });
  return targetPath;
}

/** Captures only non-secret Foundry target metadata (never bearer tokens or token files). */
function nonSecretTargetOf(opts) {
  return {
    ...(opts.foundryUrl ? { foundryUrl: opts.foundryUrl } : {}),
    org: opts.org,
    ontology: opts.ontology,
    ...(!opts.foundryUrl ? { project: opts.project, port: opts.port } : {}),
    principal: opts.principal,
  };
}

function formatRecoveryCommand(savedPath, target) {
  const parts = ['npm run -s colab:compute -- replay-receipt --input', savedPath];
  if (target?.foundryUrl) {
    parts.push('--foundry-url', target.foundryUrl);
  } else if (target?.project) {
    parts.push('--env-project', target.project, '--port', String(target.port));
  }
  if (target?.org) parts.push('--org', target.org);
  if (target?.ontology) parts.push('--ontology', target.ontology);
  if (target?.principal && target.principal !== 'infrastructure-agent') {
    parts.push('--principal', target.principal);
  }
  return parts.join(' ');
}

function validateSavedReceiptEnvelope(raw) {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new Error('Saved receipt file must contain a JSON object');
  }
  const hasEnvelopeProvenance = raw.format === RECEIPT_ENVELOPE_FORMAT
    && raw.receipt && typeof raw.receipt === 'object' && !Array.isArray(raw.receipt)
    && typeof raw.fixture === 'boolean';
  const receipt = raw.receipt && typeof raw.receipt === 'object' ? raw.receipt : raw;
  for (const field of ['receiptId', 'operationId', 'externalId', 'providerRef', 'status', 'observedAt', 'payloadDigest', 'verifiedSource']) {
    if (typeof receipt[field] !== 'string' || !receipt[field].trim()) {
      throw new Error(`Saved receipt is missing required field "${field}"`);
    }
  }
  const target = raw.target && typeof raw.target === 'object' && !Array.isArray(raw.target)
    ? {
      ...(typeof raw.target.foundryUrl === 'string' && raw.target.foundryUrl ? { foundryUrl: raw.target.foundryUrl } : {}),
      ...(typeof raw.target.org === 'string' && raw.target.org ? { org: raw.target.org } : {}),
      ...(typeof raw.target.ontology === 'string' && raw.target.ontology ? { ontology: raw.target.ontology } : {}),
      ...(typeof raw.target.project === 'string' && raw.target.project ? { project: raw.target.project } : {}),
      ...(typeof raw.target.port === 'number' && Number.isFinite(raw.target.port) ? { port: raw.target.port } : {}),
      ...(typeof raw.target.principal === 'string' && raw.target.principal ? { principal: raw.target.principal } : {}),
    }
    : undefined;
  return {
    operation: typeof raw.operation === 'string' ? raw.operation : receipt.operationId.replace(/^colab:/, ''),
    // Only an explicit v1 envelope with `fixture: false` is eligible for operational replay;
    // bare receipts or provenance-free/legacy inputs stay strictly on the isolated test path.
    fixture: hasEnvelopeProvenance ? raw.fixture : true,
    sequence: typeof raw.sequence === 'number' && Number.isFinite(raw.sequence) ? raw.sequence : undefined,
    title: typeof raw.title === 'string' ? raw.title : undefined,
    target,
    receipt,
  };
}

function resolveReplayTarget(opts, savedTarget) {
  if (!savedTarget) return opts;
  const explicit = opts.explicitTarget ?? {};
  if (explicit.foundryUrl && savedTarget.foundryUrl && opts.foundryUrl !== savedTarget.foundryUrl) {
    throw new Error(`Replay target mismatch: saved foundryUrl "${savedTarget.foundryUrl}" differs from explicit "${opts.foundryUrl}"`);
  }
  if (explicit.org && savedTarget.org && opts.org !== savedTarget.org) {
    throw new Error(`Replay target mismatch: saved org "${savedTarget.org}" differs from explicit "${opts.org}"`);
  }
  if (explicit.ontology && savedTarget.ontology && opts.ontology !== savedTarget.ontology) {
    throw new Error(`Replay target mismatch: saved ontology "${savedTarget.ontology}" differs from explicit "${opts.ontology}"`);
  }
  if (explicit.project && savedTarget.project && opts.project !== savedTarget.project) {
    throw new Error(`Replay target mismatch: saved project "${savedTarget.project}" differs from explicit "${opts.project}"`);
  }
  if (explicit.port && savedTarget.port !== undefined && opts.port !== savedTarget.port) {
    throw new Error(`Replay target mismatch: saved port "${savedTarget.port}" differs from explicit "${opts.port}"`);
  }
  return {
    ...opts,
    foundryUrl: explicit.foundryUrl ? opts.foundryUrl : (savedTarget.foundryUrl ?? opts.foundryUrl),
    org: explicit.org ? opts.org : (savedTarget.org ?? opts.org),
    ontology: explicit.ontology ? opts.ontology : (savedTarget.ontology ?? opts.ontology),
    project: explicit.project ? opts.project : (savedTarget.project ?? opts.project),
    port: explicit.port ? opts.port : (savedTarget.port ?? opts.port),
    principal: explicit.principal ? opts.principal : (savedTarget.principal ?? opts.principal),
  };
}

export async function runColabComputeCli(opts, { exec, getClient } = {}) {
  // Replay a previously preserved verified receipt without invoking Colab again.
  if (opts.command === 'replay-receipt' || opts.replayReceiptPath) {
    const replaySource = opts.replayReceiptPath ?? opts.inputRaw;
    if (!replaySource) {
      throw new Error('replay-receipt requires --input <saved-receipt.json> or --replay-receipt <saved-receipt.json>');
    }
    const envelope = validateSavedReceiptEnvelope(loadInputJson(replaySource));
    const effectiveOpts = resolveReplayTarget(opts, envelope.target);
    if (effectiveOpts.foundryUrl) normalizeBaseUrl(effectiveOpts.foundryUrl);
    if (envelope.fixture) {
      assertFixturePostAllowed(effectiveOpts, { hasInjectedClient: Boolean(getClient) });
    }
    const effectiveSequence = effectiveOpts.sequence ?? envelope.sequence ?? 1;
    const effectiveTitle = effectiveOpts.title ?? envelope.title;
    if (effectiveOpts.dryRun) {
      return {
        mode: 'replay-receipt-dry-run',
        operation: envelope.operation,
        receipt: envelope.receipt,
        sequence: effectiveSequence,
        target: nonSecretTargetOf(effectiveOpts),
        postedReceipt: false,
        exitCode: 0,
      };
    }
    const client = getClient
      ? await getClient(effectiveOpts.principal, effectiveOpts)
      : await resolveFoundryClient(effectiveOpts, effectiveOpts.principal);
    await recordColabReceiptInFoundry(client, envelope.receipt, {
      sequence: effectiveSequence,
      title: effectiveTitle,
    });
    return {
      mode: 'replay-receipt',
      operation: envelope.operation,
      receipt: envelope.receipt,
      sequence: effectiveSequence,
      target: nonSecretTargetOf(effectiveOpts),
      postedReceipt: true,
      exitCode: 0,
    };
  }

  // Fail closed on incomplete --fixture BEFORE selecting live transport.
  const fixture = opts.fixturePath ? JSON.parse(readFileSync(opts.fixturePath, 'utf8')) : undefined;
  if (opts.fixturePath) {
    if (!fixture || typeof fixture !== 'object' || Array.isArray(fixture)
      || !fixture.responses || typeof fixture.responses !== 'object' || Array.isArray(fixture.responses)) {
      throw new Error(`Fixture ${opts.fixturePath} must be a JSON object with a non-null "responses" map (refusing to fall back to live Colab)`);
    }
  }
  const transport = exec ?? (fixture ? fixtureExec(fixture.responses) : undefined);

  if (opts.command === 'verify-cli') {
    const verification = await verifyColabCliCapabilities(transport ? { exec: transport } : {});
    return { mode: 'verify-cli', ...verification, exitCode: verification.ok ? 0 : 1 };
  }

  if (!COLAB_COMPUTE_OPERATIONS.includes(opts.command)) {
    throw new Error(`Unsupported command "${opts.command}". Expected "verify-cli", "replay-receipt", or one of: ${COLAB_COMPUTE_OPERATIONS.join(', ')}`);
  }

  // Enforce fixture-to-operational-Foundry isolation BEFORE executing any operation.
  if (opts.fixturePath && opts.postReceipt && !opts.dryRun) {
    assertFixturePostAllowed(opts, { hasInjectedClient: Boolean(getClient) });
  }

  const input = loadInputJson(opts.inputRaw, fixture?.input);
  const validated = validateColabInput(opts.command, input);
  // Reject credential-bearing or malformed --foundry-url BEFORE mutating Colab or writing any receipt envelope.
  if (opts.foundryUrl) normalizeBaseUrl(opts.foundryUrl);

  // Validate --receipt-out destination BEFORE mutating Colab so a bad path never strands a stop receipt.
  if (opts.receiptOut) {
    validateReceiptOutputPath(opts.receiptOut);
  } else if (opts.postReceipt && !opts.dryRun) {
    validateReceiptOutputPath(join(opts.artifactDir, 'receipts', 'probe.json'));
  }

  // Without a fixture, --dry-run never mutates live Colab; it validates input and performs read-only CLI capability checks.
  if (opts.dryRun && !transport) {
    const cli = await verifyColabCliCapabilities();
    return {
      mode: 'dry-run',
      operation: opts.command,
      validatedInput: validated,
      cli,
      postedReceipt: false,
      exitCode: cli.ok ? 0 : 1,
    };
  }

  const adapter = createColabComputeAdapter({
    ...(transport ? { exec: transport } : {}),
    config: opts.config,
    artifactDir: opts.artifactDir,
    ...(fixture?.now ? { now: () => fixture.now } : {}),
  });
  const result = await adapter.execute(opts.command, validated);
  const effectiveSequence = opts.sequence ?? 1;
  const savedTarget = nonSecretTargetOf(opts);

  // Persist verified receipt BEFORE attempting Foundry upload so transient post failures never lose stop/endpoint evidence.
  let savedReceiptPath;
  if (result.receipt && (opts.receiptOut || (opts.postReceipt && !opts.dryRun))) {
    const outPath = opts.receiptOut ?? defaultReceiptFilePath(opts.artifactDir, result.receipt.receiptId);
    const envelope = {
      format: RECEIPT_ENVELOPE_FORMAT,
      operation: opts.command,
      fixture: Boolean(opts.fixturePath),
      sequence: effectiveSequence,
      ...(opts.title ? { title: opts.title } : {}),
      target: savedTarget,
      savedAt: new Date().toISOString(),
      receipt: result.receipt,
    };
    try {
      savedReceiptPath = persistReceiptEnvelope(outPath, envelope);
    } catch (persistErr) {
      const detail = persistErr instanceof Error ? persistErr.message : String(persistErr);
      const wrapped = new Error(
        `Failed to save verified receipt ${result.receipt.receiptId} to ${outPath} (${detail}). `
        + `Verified receipt payload: ${JSON.stringify(envelope)}`,
        { cause: persistErr },
      );
      wrapped.receipt = result.receipt;
      wrapped.envelope = envelope;
      throw wrapped;
    }
  }

  let postedReceipt = false;
  if (opts.postReceipt && !opts.dryRun) {
    if (!result.receipt) {
      throw new Error(`Operation ${opts.command} does not produce an ExecutionReceipt to post`);
    }
    try {
      const client = getClient ? await getClient(opts.principal, opts) : await resolveFoundryClient(opts, opts.principal);
      await recordColabReceiptInFoundry(client, result.receipt, { sequence: effectiveSequence, title: opts.title });
      postedReceipt = true;
    } catch (error) {
      const detail = error instanceof Error ? error.message : String(error);
      const recoveryCmd = formatRecoveryCommand(savedReceiptPath, savedTarget);
      const wrapped = new Error(
        `Failed to post verified receipt ${result.receipt.receiptId} to Foundry (${detail}). `
        + `Original receipt preserved at ${savedReceiptPath}; retry without re-running Colab via: ${recoveryCmd}`,
        { cause: error },
      );
      wrapped.receipt = result.receipt;
      wrapped.receiptPath = savedReceiptPath;
      wrapped.recoveryCommand = recoveryCmd;
      throw wrapped;
    }
  }

  return {
    mode: opts.dryRun ? 'dry-run' : 'execute',
    operation: opts.command,
    result,
    ...(savedReceiptPath ? { receiptPath: savedReceiptPath } : {}),
    postedReceipt,
    exitCode: 0,
  };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const opts = parseColabComputeArgs(process.argv.slice(2));
    if (opts.help || !opts.command) {
      console.log(USAGE);
      process.exit(0);
    }
    const output = await runColabComputeCli(opts);
    const { exitCode, ...body } = output;
    console.log(JSON.stringify(body, null, 2));
    if (exitCode) process.exitCode = exitCode;
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  }
}
