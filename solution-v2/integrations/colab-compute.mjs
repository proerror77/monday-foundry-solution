// Safe sandbox-compute adapter for the 7 Google Colab §4.6 compute-lifecycle operations:
//   AllocateCompute, PrepareResearchEnvironment, SubmitComputeJob, ReadComputeJobStatus,
//   CollectArtifacts, CancelComputeJob, ReleaseCompute.
//
// Security & empirical CLI boundaries (aligned with live `colab` v0.8.0 `--help`):
// - Strictly scoped to sandbox/research compute lifecycle; zero live trading or production risk operations.
// - Shell-free allowlist runner (`execFile` via `cli.mjs`), strict typed argument validation, zero shell interpolation.
// - Strict output redaction (emails, bearer/OAuth/API tokens, private keys never persist in receipts or errors).
// - Verifies `colab version` is semver-compatible with `ADAPTERS.colab.verifiedWith` (`>=0.8.0 <0.9.0`) before executing.
// - Zero fake CLI flags:
//   * `colab new` uses `--high-mem` (not `--high-memory`).
//   * `colab exec` uses `-s <session> -f <local_script> --env KEY=VALUE` (real `colab exec` flags).
//   * `colab download` uses positional `<remote_path> <local_path>` with `-s <session>` (not `--remote`/`--output`).
// - Produces canonical SHA-256 payload digests and artifact digests, with readback verification into Foundry records.
import { createHash } from 'node:crypto';
import { lstatSync, mkdirSync, readFileSync, realpathSync } from 'node:fs';
import { dirname, isAbsolute, join, sep } from 'node:path';
import { ADAPTERS, CAPABILITIES, checkAdapterVersion } from '../resources/catalogue.mjs';
import { runner } from './cli.mjs';
import { parseSessions, parseUsage, parseVersion } from './colab.mjs';
import { assertNoSecrets, redactText } from './redact.mjs';

const GPUS = new Set(['T4', 'L4', 'G4', 'H100', 'A100']);
const TPUS = new Set(['V5E1', 'V6E1']);
const ACCELERATORS = new Set(['NONE', ...GPUS, ...TPUS]);
const SESSION_RE = /^[a-z0-9][a-z0-9-]{0,39}$/;
const SHA256_RE = /^[a-f0-9]{64}$/;
const JOB_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const ENVSPEC_RE = /^[A-Za-z0-9][A-Za-z0-9._:/-]{0,119}$/;
const RELPATH_RE = /^[A-Za-z0-9][A-Za-z0-9._/-]{0,180}$/;
const LOCALFILE_RE = /^\/[A-Za-z0-9._/-]{1,240}$/;

export const COLAB_COMPUTE_OPERATIONS = CAPABILITIES
  .filter(c => c.provider === 'colab' && c.executor === 'colab-compute')
  .map(c => c.operation);

/** Read-only CLI help verification contract checked against the real `colab` v0.8.0 CLI. */
export const COLAB_CLI_FLAG_CONTRACT = {
  new: { args: ['help', 'new'], requiredTokens: ['--session', '-s', '--gpu', '--tpu', '--high-mem'] },
  exec: { args: ['help', 'exec'], requiredTokens: ['--session', '-s', '--file', '-f', '--env'] },
  download: { args: ['help', 'download'], requiredTokens: ['remote_path', 'local_path', '--session', '-s'] },
  status: { args: ['help', 'status'], requiredTokens: ['--session', '-s'] },
  log: { args: ['help', 'log'], requiredTokens: ['--session', '-s'] },
  'restart-kernel': { args: ['help', 'restart-kernel'], requiredTokens: ['--session', '-s'] },
  stop: { args: ['help', 'stop'], requiredTokens: ['--session', '-s'] },
};

const COLAB_HELP_COMMANDS = [
  ['version'],
  ...Object.values(COLAB_CLI_FLAG_CONTRACT).map(entry => entry.args),
];

/** Shell-free allowlisted command templates matching real `colab` v0.8.0 flags verbatim. */
export const COLAB_COMPUTE_COMMANDS = [
  ['version'],
  ['--config={config}', '--auth=adc', 'sessions'],
  ['--config={config}', '--auth=adc', 'usage'],
  ['--config={config}', '--auth=adc', 'status', '-s', '{session}'],
  ['--config={config}', '--auth=adc', 'log', '-s', '{session}'],
  ['--config={config}', '--auth=adc', 'new', '-s', '{session}'],
  ['--config={config}', '--auth=adc', 'new', '-s', '{session}', '--high-mem'],
  ['--config={config}', '--auth=adc', 'new', '-s', '{session}', '--gpu', '{gpu}'],
  ['--config={config}', '--auth=adc', 'new', '-s', '{session}', '--gpu', '{gpu}', '--high-mem'],
  ['--config={config}', '--auth=adc', 'new', '-s', '{session}', '--tpu', '{tpu}'],
  ['--config={config}', '--auth=adc', 'new', '-s', '{session}', '--tpu', '{tpu}', '--high-mem'],
  ['--config={config}', '--auth=adc', 'exec', '-s', '{session}', '-f', '{localfile}', '--env', 'MONDAY_ENV_SPEC={envspec}', '--env', 'MONDAY_LOCKFILE_DIGEST={digest}'],
  ['--config={config}', '--auth=adc', 'exec', '-s', '{session}', '-f', '{localfile}', '--env', 'MONDAY_JOB_ID={job}', '--env', 'MONDAY_SCRIPT_DIGEST={digest}', '--env', 'MONDAY_INPUT_DIGEST={digest}'],
  ['--config={config}', '--auth=adc', 'download', '-s', '{session}', '{relpath}', '{localfile}'],
  ['--config={config}', '--auth=adc', 'restart-kernel', '-s', '{session}'],
  ['--config={config}', '--auth=adc', 'stop', '-s', '{session}'],
];

export const sha256Hex = value => createHash('sha256').update(typeof value === 'string' || Buffer.isBuffer(value) ? value : JSON.stringify(value)).digest('hex');

/** Strips raw emails, OAuth/Bearer/API tokens, private IPs, SSH keys, credentialed URIs and private key blocks. */
export const redactOutput = redactText;

function assertRelativePath(p) {
  if (typeof p !== 'string' || !RELPATH_RE.test(p) || /(?:^|\/)\.\.(?:\/|$)/.test(p) || p.includes('..') || p.startsWith('/') || p.includes('\\') || p.includes('\0')) {
    throw new Error(`Invalid relative artifact path: ${redactOutput(p)}`);
  }
}

function assertLocalScriptPath(p, label) {
  if (typeof p !== 'string' || !isAbsolute(p) || !LOCALFILE_RE.test(p) || /(?:^|\/)\.\.(?:\/|$)/.test(p) || p.includes('..') || p.includes('\\') || p.includes('\0')) {
    throw new Error(`Invalid ${label} path: ${redactOutput(p)}`);
  }
}

function verifyLocalScriptFile(scriptPath, { expectedDigest, requireExists = false } = {}) {
  let st;
  try {
    st = lstatSync(scriptPath);
  } catch (error) {
    if (error?.code === 'ENOENT' && !requireExists) return undefined;
    throw new Error(`Script file is not readable: ${redactOutput(scriptPath)}`);
  }
  if (st.isSymbolicLink()) {
    throw new Error(`Script file must not be a symbolic link: ${redactOutput(scriptPath)}`);
  }
  if (!st.isFile()) {
    throw new Error(`Script path must be a regular file: ${redactOutput(scriptPath)}`);
  }
  const digest = sha256Hex(readFileSync(scriptPath));
  if (expectedDigest && digest !== expectedDigest) {
    throw new Error(`Local script SHA-256 mismatch for ${redactOutput(scriptPath)}: expected ${expectedDigest}, got ${digest}`);
  }
  return digest;
}

function resolveConfinedArtifactFile(artifactDir, relPath) {
  const localPath = join(artifactDir, relPath);
  const segments = relPath.split('/').filter(Boolean);
  let cursor = artifactDir;
  let targetStat;
  for (let i = 0; i < segments.length; i += 1) {
    cursor = join(cursor, segments[i]);
    let st;
    try {
      st = lstatSync(cursor);
    } catch (error) {
      if (error?.code === 'ENOENT') return undefined;
      throw error;
    }
    if (st.isSymbolicLink()) {
      throw new Error(`CollectArtifacts rejected symbolic link for ${redactOutput(relPath)}`);
    }
    if (i === segments.length - 1) targetStat = st;
  }
  if (!targetStat || !targetStat.isFile()) {
    throw new Error(`CollectArtifacts expected a regular file for ${redactOutput(relPath)}`);
  }
  const realBase = realpathSync(artifactDir);
  const realTarget = realpathSync(localPath);
  const prefix = realBase.endsWith(sep) ? realBase : `${realBase}${sep}`;
  if (!realTarget.startsWith(prefix)) {
    throw new Error(`CollectArtifacts path escapes artifactDir: ${redactOutput(relPath)}`);
  }
  return realTarget;
}

function prepareConfinedArtifactTarget(artifactDir, relPath) {
  const target = join(artifactDir, relPath);
  const parent = dirname(target);
  // Reject any existing symlink along the parent path before creating subdirectories.
  const segments = relPath.split('/').filter(Boolean);
  let cursor = artifactDir;
  for (let i = 0; i < segments.length; i += 1) {
    cursor = join(cursor, segments[i]);
    try {
      if (lstatSync(cursor).isSymbolicLink()) {
        throw new Error(`CollectArtifacts rejected symbolic link for ${redactOutput(relPath)}`);
      }
    } catch (error) {
      if (error?.code !== 'ENOENT') throw error;
    }
  }
  mkdirSync(parent, { recursive: true });
  const realBase = realpathSync(artifactDir);
  const realParent = realpathSync(parent);
  const prefix = realBase.endsWith(sep) ? realBase : `${realBase}${sep}`;
  if (realParent !== realBase && !realParent.startsWith(prefix)) {
    throw new Error(`CollectArtifacts target directory escapes artifactDir: ${redactOutput(relPath)}`);
  }
  return join(realParent, segments.at(-1));
}

/**
 * Read-only verification of the locally installed (or fixture-backed) `colab` CLI binary:
 * checks semver compatibility against `ADAPTERS.colab.verifiedWith` and confirms every required
 * subcommand flag in `COLAB_CLI_FLAG_CONTRACT` exists in `colab help <subcommand>`.
 * Never allocates, runs, or mutates any Colab session.
 */
export async function verifyColabCliCapabilities({ exec } = {}) {
  const run = runner(ADAPTERS.colab.program, COLAB_HELP_COMMANDS, exec ? { exec } : {});
  const ver = await run(['version']);
  const detectedVersion = ver.exitCode === 0 ? parseVersion(ver.stdout) : undefined;
  const versionCheck = checkAdapterVersion('colab', detectedVersion);
  const subcommands = {};
  let allFlagsOk = true;
  for (const [name, spec] of Object.entries(COLAB_CLI_FLAG_CONTRACT)) {
    const res = await run(spec.args);
    const flat = String(res.stdout ?? '').replace(/[│╭╮╰╯─]/g, ' ');
    const missing = res.exitCode === 0
      ? spec.requiredTokens.filter(tok => !flat.includes(tok))
      : [...spec.requiredTokens];
    const ok = res.exitCode === 0 && missing.length === 0;
    if (!ok) allFlagsOk = false;
    subcommands[name] = { ok, exitCode: res.exitCode, missing };
  }
  return {
    ok: versionCheck.compatible && allFlagsOk,
    versionCheck,
    subcommands,
  };
}

/** Validates typed arguments for each of the 7 Colab compute-lifecycle operations before invoking any CLI command. */
export function validateColabInput(operation, input) {
  if (!COLAB_COMPUTE_OPERATIONS.includes(operation)) {
    throw new Error(`Unsupported Colab compute operation: ${operation}`);
  }
  if (!input || typeof input !== 'object' || Array.isArray(input)) {
    throw new Error(`${operation} requires an object input`);
  }
  if (!SESSION_RE.test(input.session ?? '')) {
    throw new Error(`${operation} requires a valid session (ComputeLease id matching ^[a-z0-9][a-z0-9-]{0,39}$)`);
  }
  switch (operation) {
    case 'AllocateCompute':
      if (!ACCELERATORS.has(input.accelerator)) throw new Error(`Invalid accelerator: ${input.accelerator}`);
      if (typeof input.highMemory !== 'boolean') throw new Error('AllocateCompute requires boolean highMemory');
      return { session: input.session, accelerator: input.accelerator, highMemory: input.highMemory };
    case 'PrepareResearchEnvironment':
      if (!ENVSPEC_RE.test(input.environmentSpecId ?? '')) throw new Error('Invalid environmentSpecId');
      if (!SHA256_RE.test(input.lockfileDigest ?? '')) throw new Error('PrepareResearchEnvironment requires a SHA-256 lockfileDigest');
      assertLocalScriptPath(input.scriptPath, 'PrepareResearchEnvironment scriptPath');
      return { session: input.session, environmentSpecId: input.environmentSpecId, lockfileDigest: input.lockfileDigest, scriptPath: input.scriptPath };
    case 'SubmitComputeJob':
      if (!JOB_RE.test(input.jobId ?? '')) throw new Error('Invalid jobId');
      assertLocalScriptPath(input.scriptPath, 'SubmitComputeJob scriptPath');
      if (!SHA256_RE.test(input.scriptDigest ?? '')) throw new Error('SubmitComputeJob requires a SHA-256 scriptDigest');
      if (!SHA256_RE.test(input.inputDigest ?? '')) throw new Error('SubmitComputeJob requires a SHA-256 inputDigest');
      return { session: input.session, jobId: input.jobId, scriptPath: input.scriptPath, scriptDigest: input.scriptDigest, inputDigest: input.inputDigest };
    case 'ReadComputeJobStatus':
      return { session: input.session };
    case 'CollectArtifacts':
      if (!Array.isArray(input.paths) || !input.paths.length || input.paths.length > 50) {
        throw new Error('CollectArtifacts requires 1..50 relative paths');
      }
      for (const path of input.paths) assertRelativePath(path);
      return { session: input.session, paths: [...input.paths], expectedDigests: input.expectedDigests };
    case 'CancelComputeJob':
      if (!JOB_RE.test(input.jobId ?? '')) throw new Error('CancelComputeJob requires a valid jobId');
      return { session: input.session, jobId: input.jobId };
    case 'ReleaseCompute':
      return { session: input.session };
    default:
      throw new Error(`Unsupported Colab compute operation: ${operation}`);
  }
}

const parseField = (text, label) => new RegExp(`^${label}:\\s*(.+?)\\s*$`, 'mi').exec(String(text ?? ''))?.[1];

export function parseStatusOutput(text) {
  const status = parseField(text, 'Status')?.toLowerCase();
  const lastExecutionAt = parseField(text, 'Last execution');
  const jobId = parseField(text, 'Job');
  return { status, lastExecutionAt, jobId };
}

function buildReceipt({ operation, session, externalId, status, observedAt, commands, details, versionCheck }) {
  const sanitizedCommands = commands.map(({ command, exitCode, sha256 }) => ({ command: redactOutput(command), exitCode, sha256 }));
  const detectedVersion = versionCheck?.detectedVersion ?? ADAPTERS.colab.verifiedWith;
  const cliVersion = {
    detectedVersion,
    verifiedWith: ADAPTERS.colab.verifiedWith,
    exactMatch: versionCheck?.exactMatch ?? true,
    ...(versionCheck?.warning ? { warning: versionCheck.warning } : {}),
  };
  const payload = { operation, session, externalId, status, observedAt, cliVersion, commands: sanitizedCommands, details };
  const payloadDigest = sha256Hex(payload);
  const receiptId = `rcpt:colab:${operation}:${session}:${payloadDigest.slice(0, 16)}`;
  const receipt = {
    receiptId,
    operationId: `colab:${operation}`,
    externalId,
    providerRef: 'colab',
    status,
    observedAt,
    payloadDigest,
    verifiedSource: `colab:${ADAPTERS.colab.name}/${detectedVersion}`,
    cliVersion,
    commands: sanitizedCommands,
  };
  assertNoSecrets(receipt, `colab ${operation} receipt`);
  return receipt;
}

/**
 * Creates a safe sandbox-compute adapter for the 7 Colab §4.6 operations.
 * Supports deterministic fixture/mock `exec` transport so CI and e2e tests never consume real Colab quota.
 */
export function createColabComputeAdapter({
  exec,
  config = '/tmp/monday-colab-sandbox.json',
  artifactDir = '/tmp/monday-colab-artifacts',
  now = () => new Date().toISOString(),
  requireLocalScripts = !exec,
} = {}) {
  const run = runner(ADAPTERS.colab.program, COLAB_COMPUTE_COMMANDS, exec ? { exec } : {});
  const cfg = `--config=${config}`;
  const call = async (args, commands) => {
    const res = await run(args);
    const cleanOut = redactOutput(res.stdout);
    const cleanErr = redactOutput(res.stderr);
    const outSha = sha256Hex(cleanOut);
    commands.push({ command: res.command, exitCode: res.exitCode, sha256: outSha });
    return { ...res, stdout: cleanOut, stderr: cleanErr, sha256: outSha };
  };

  async function requireVerifiedCli(commands) {
    const ver = await call(['version'], commands);
    const parsed = parseVersion(ver.stdout);
    const check = checkAdapterVersion('colab', parsed);
    if (ver.exitCode !== 0 || !check.compatible) {
      throw new Error(`Colab CLI version ${parsed ?? 'unknown'} is incompatible with verifiedWith ${ADAPTERS.colab.verifiedWith} (supported ${check.supportedRange})`);
    }
    return check;
  }

  const ops = {
    async AllocateCompute(rawInput) {
      const { session, accelerator, highMemory } = validateColabInput('AllocateCompute', rawInput);
      const commands = [];
      const versionCheck = await requireVerifiedCli(commands);
      const observedAt = now();
      const expectedShape = highMemory ? 'HIGHMEM' : 'STANDARD';

      const before = await call([cfg, '--auth=adc', 'sessions'], commands);
      if (before.exitCode !== 0) throw new Error(`colab sessions failed: ${before.stderr}`);
      const existing = parseSessions(before.stdout).find(s => s.name === session);
      if (existing) {
        if (existing.hardware !== accelerator || existing.shape !== expectedShape) {
          throw new Error(`Existing session ${session} has hardware ${existing.hardware}/${existing.shape}, expected ${accelerator}/${expectedShape}`);
        }
        const receipt = buildReceipt({
          operation: 'AllocateCompute', session, externalId: existing.endpoint, status: 'allocated', observedAt, commands, versionCheck,
          details: { endpoint: existing.endpoint, accelerator: existing.hardware, shape: existing.shape, idempotentReuse: true },
        });
        return { endpoint: existing.endpoint, accelerator: existing.hardware, shape: existing.shape, receipt };
      }

      const newArgs = [cfg, '--auth=adc', 'new', '-s', session];
      if (GPUS.has(accelerator)) newArgs.push('--gpu', accelerator);
      else if (TPUS.has(accelerator)) newArgs.push('--tpu', accelerator);
      if (highMemory) newArgs.push('--high-mem');

      const created = await call(newArgs, commands);
      if (created.exitCode !== 0) throw new Error(`colab new failed: ${created.stderr}`);

      const after = await call([cfg, '--auth=adc', 'sessions'], commands);
      if (after.exitCode !== 0) throw new Error(`colab sessions readback failed: ${after.stderr}`);
      const verified = parseSessions(after.stdout).find(s => s.name === session);
      if (!verified || verified.hardware !== accelerator || verified.shape !== expectedShape) {
        throw new Error(`Allocation readback verification failed for session ${session}`);
      }
      const receipt = buildReceipt({
        operation: 'AllocateCompute', session, externalId: verified.endpoint, status: 'allocated', observedAt, commands, versionCheck,
        details: { endpoint: verified.endpoint, accelerator: verified.hardware, shape: verified.shape },
      });
      return { endpoint: verified.endpoint, accelerator: verified.hardware, shape: verified.shape, receipt };
    },

    async PrepareResearchEnvironment(rawInput) {
      const { session, environmentSpecId, lockfileDigest, scriptPath } = validateColabInput('PrepareResearchEnvironment', rawInput);
      verifyLocalScriptFile(scriptPath, { requireExists: requireLocalScripts });
      const commands = [];
      const versionCheck = await requireVerifiedCli(commands);
      const observedAt = now();

      const prepared = await call([
        cfg, '--auth=adc', 'exec', '-s', session, '-f', scriptPath,
        '--env', `MONDAY_ENV_SPEC=${environmentSpecId}`,
        '--env', `MONDAY_LOCKFILE_DIGEST=${lockfileDigest}`,
      ], commands);
      if (prepared.exitCode !== 0) throw new Error(`PrepareResearchEnvironment failed: ${prepared.stderr}`);
      const environmentDigest = parseField(prepared.stdout, 'Environment digest');
      if (!SHA256_RE.test(environmentDigest ?? '') || environmentDigest !== lockfileDigest) {
        throw new Error(`Environment digest mismatch for ${session}: expected ${lockfileDigest}, got ${environmentDigest ?? 'missing'}`);
      }
      const receipt = buildReceipt({
        operation: 'PrepareResearchEnvironment', session, externalId: `${session}:${environmentSpecId}`,
        status: 'ready', observedAt, commands, versionCheck, details: { environmentSpecId, environmentDigest },
      });
      return { environmentDigest, receipt };
    },

    async SubmitComputeJob(rawInput) {
      const { session, jobId, scriptPath, scriptDigest, inputDigest } = validateColabInput('SubmitComputeJob', rawInput);
      verifyLocalScriptFile(scriptPath, { expectedDigest: scriptDigest, requireExists: requireLocalScripts });
      const commands = [];
      const versionCheck = await requireVerifiedCli(commands);
      const observedAt = now();

      const statusRes = await call([cfg, '--auth=adc', 'status', '-s', session], commands);
      const current = statusRes.exitCode === 0 ? parseStatusOutput(statusRes.stdout) : {};
      if (current.jobId === jobId && (current.status === 'accepted' || current.status === 'running')) {
        const receipt = buildReceipt({
          operation: 'SubmitComputeJob', session, externalId: `${session}:${jobId}`, status: current.status, observedAt, commands, versionCheck,
          details: { jobId, scriptDigest, inputDigest, idempotentReuse: true },
        });
        return { status: current.status, receipt };
      }

      const submitted = await call([
        cfg, '--auth=adc', 'exec', '-s', session, '-f', scriptPath,
        '--env', `MONDAY_JOB_ID=${jobId}`,
        '--env', `MONDAY_SCRIPT_DIGEST=${scriptDigest}`,
        '--env', `MONDAY_INPUT_DIGEST=${inputDigest}`,
      ], commands);
      if (submitted.exitCode !== 0) throw new Error(`SubmitComputeJob failed: ${submitted.stderr}`);
      const parsedStatus = (parseField(submitted.stdout, 'Status') ?? '').toLowerCase();
      if (parsedStatus !== 'accepted' && parsedStatus !== 'running') {
        throw new Error(`SubmitComputeJob returned unexpected status: ${parsedStatus || 'missing'}`);
      }
      const externalId = parseField(submitted.stdout, 'External job') ?? `${session}:${jobId}`;
      const receipt = buildReceipt({
        operation: 'SubmitComputeJob', session, externalId, status: parsedStatus, observedAt, commands, versionCheck,
        details: { jobId, scriptDigest, inputDigest },
      });
      return { status: parsedStatus, receipt };
    },

    async ReadComputeJobStatus(rawInput) {
      const { session } = validateColabInput('ReadComputeJobStatus', rawInput);
      const commands = [];
      await requireVerifiedCli(commands);
      const observedAt = now();

      const sessionsRes = await call([cfg, '--auth=adc', 'sessions'], commands);
      if (sessionsRes.exitCode !== 0) return { status: 'unknown', lastExecutionAt: observedAt };
      const present = parseSessions(sessionsRes.stdout).some(s => s.name === session);
      if (!present) return { status: 'unknown', lastExecutionAt: observedAt };

      const statusRes = await call([cfg, '--auth=adc', 'status', '-s', session], commands);
      await call([cfg, '--auth=adc', 'log', '-s', session], commands);
      if (statusRes.exitCode !== 0) return { status: 'unknown', lastExecutionAt: observedAt };
      const parsed = parseStatusOutput(statusRes.stdout);
      return {
        status: parsed.status ?? 'unknown',
        lastExecutionAt: parsed.lastExecutionAt ?? observedAt,
      };
    },

    async CollectArtifacts(rawInput) {
      const { session, paths, expectedDigests } = validateColabInput('CollectArtifacts', rawInput);
      const commands = [];
      const versionCheck = await requireVerifiedCli(commands);
      const observedAt = now();
      const artifacts = [];

      for (const relPath of paths) {
        const localTarget = prepareConfinedArtifactTarget(artifactDir, relPath);
        const res = await call([cfg, '--auth=adc', 'download', '-s', session, relPath, localTarget], commands);
        if (res.exitCode !== 0) throw new Error(`CollectArtifacts failed for ${relPath}: ${res.stderr}`);
        let digest = parseField(res.stdout, 'SHA256');
        const safeLocalPath = resolveConfinedArtifactFile(artifactDir, relPath);
        if (safeLocalPath) {
          digest = sha256Hex(readFileSync(safeLocalPath));
        }
        if (!SHA256_RE.test(digest ?? '')) {
          throw new Error(`CollectArtifacts could not verify SHA-256 digest for ${relPath}`);
        }
        if (expectedDigests && Object.hasOwn(expectedDigests, relPath) && expectedDigests[relPath] !== digest) {
          throw new Error(`Artifact digest mismatch for ${relPath}: expected ${expectedDigests[relPath]}, got ${digest}`);
        }
        artifacts.push({ path: relPath, sha256: digest });
      }
      const receipt = buildReceipt({
        operation: 'CollectArtifacts', session, externalId: `${session}:artifacts:${artifacts.length}`,
        status: 'succeeded', observedAt, commands, versionCheck, details: { artifacts },
      });
      return { artifacts, receipt };
    },

    async CancelComputeJob(rawInput) {
      const { session, jobId } = validateColabInput('CancelComputeJob', rawInput);
      const commands = [];
      const versionCheck = await requireVerifiedCli(commands);
      const observedAt = now();

      const before = await call([cfg, '--auth=adc', 'status', '-s', session], commands);
      const beforeStatus = before.exitCode === 0 ? parseStatusOutput(before.stdout).status : undefined;
      if (beforeStatus === 'idle' || beforeStatus === 'succeeded' || beforeStatus === 'canceled') {
        const receipt = buildReceipt({
          operation: 'CancelComputeJob', session, externalId: `${session}:${jobId}`, status: 'canceled', observedAt, commands, versionCheck,
          details: { jobId, runtimeStatus: beforeStatus, idempotentNoop: true },
        });
        return { receipt };
      }

      const restarted = await call([cfg, '--auth=adc', 'restart-kernel', '-s', session], commands);
      if (restarted.exitCode !== 0) throw new Error(`CancelComputeJob restart-kernel failed: ${restarted.stderr}`);
      const after = await call([cfg, '--auth=adc', 'status', '-s', session], commands);
      const afterStatus = after.exitCode === 0 ? parseStatusOutput(after.stdout).status : undefined;
      if (afterStatus !== 'idle') {
        throw new Error(`CancelComputeJob readback expected idle runtime, got ${afterStatus ?? 'unknown'}`);
      }
      const receipt = buildReceipt({
        operation: 'CancelComputeJob', session, externalId: `${session}:${jobId}`, status: 'canceled', observedAt, commands, versionCheck,
        details: { jobId, runtimeStatus: afterStatus },
      });
      return { receipt };
    },

    async ReleaseCompute(rawInput) {
      const { session } = validateColabInput('ReleaseCompute', rawInput);
      const commands = [];
      const versionCheck = await requireVerifiedCli(commands);
      const observedAt = now();

      const before = await call([cfg, '--auth=adc', 'sessions'], commands);
      if (before.exitCode !== 0) throw new Error(`colab sessions failed: ${before.stderr}`);
      const existing = parseSessions(before.stdout).find(s => s.name === session);
      if (!existing) {
        const usageRes = await call([cfg, '--auth=adc', 'usage'], commands);
        const usage = usageRes.exitCode === 0 ? parseUsage(usageRes.stdout) : undefined;
        const receipt = buildReceipt({
          operation: 'ReleaseCompute', session, externalId: `${session}:released`, status: 'released', observedAt, commands, versionCheck,
          details: { idempotentNoop: true, usage },
        });
        return { receipt, usage };
      }

      const stopped = await call([cfg, '--auth=adc', 'stop', '-s', session], commands);
      if (stopped.exitCode !== 0) throw new Error(`ReleaseCompute stop failed: ${stopped.stderr}`);

      const after = await call([cfg, '--auth=adc', 'sessions'], commands);
      if (after.exitCode !== 0) throw new Error(`ReleaseCompute sessions readback failed: ${after.stderr}`);
      if (parseSessions(after.stdout).some(s => s.name === session)) {
        throw new Error(`ReleaseCompute readback failed: session ${session} is still assigned`);
      }
      const usageRes = await call([cfg, '--auth=adc', 'usage'], commands);
      const usage = usageRes.exitCode === 0 ? parseUsage(usageRes.stdout) : undefined;
      const receipt = buildReceipt({
        operation: 'ReleaseCompute', session, externalId: existing.endpoint, status: 'released', observedAt, commands, versionCheck,
        details: { releasedEndpoint: existing.endpoint, usage },
      });
      return { receipt, usage };
    },
  };

  return {
    ...ops,
    async execute(operation, input) {
      if (!Object.hasOwn(ops, operation)) throw new Error(`Unsupported Colab compute operation: ${operation}`);
      return ops[operation](input);
    },
  };
}

/**
 * Records a verified Colab adapter receipt inside Foundry via `RecordExecutionReceipt`,
 * using the receiptId as deterministic idempotency requestId.
 */
export async function recordColabReceiptInFoundry(client, receipt, { title, sequence = 1, artifactRefs } = {}) {
  return client.apply('RecordExecutionReceipt', {
    receiptId: receipt.receiptId,
    title: title ?? `${receipt.operationId} (${receipt.status})`,
    operationId: receipt.operationId,
    externalId: receipt.externalId,
    providerRef: receipt.providerRef,
    status: receipt.status,
    sequence,
    observedAt: receipt.observedAt,
    payloadDigest: receipt.payloadDigest,
    verifiedSource: receipt.verifiedSource,
    ...(artifactRefs?.length ? { artifactRefs } : {}),
  }, `receipt:${receipt.receiptId}`);
}
