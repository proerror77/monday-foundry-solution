// Safe sandbox-compute adapter for the 7 Google Colab §4.6 compute-lifecycle operations:
//   AllocateCompute, PrepareResearchEnvironment, SubmitComputeJob, ReadComputeJobStatus,
//   CollectArtifacts, CancelComputeJob, ReleaseCompute.
//
// Security & empirical CLI boundaries (aligned with live `colab` v0.8.0 `--help` and CLI source):
// - Strictly scoped to sandbox/research compute lifecycle; zero live trading or production risk operations.
// - Shell-free allowlist runner (`execFile` via `cli.mjs`), strict typed argument validation, zero shell interpolation.
// - Strict output redaction (emails, bearer/OAuth/API tokens, private keys never persist in receipts or errors).
// - Verifies `colab version` is semver-compatible with `ADAPTERS.colab.verifiedWith` (`>=0.8.0 <0.9.0`) before executing.
// - Prevents local script TOCTOU by reading/hashing once and staging verified bytes into a private 0600 temp file.
// - Uses an adapter-controlled setup wrapper (random nonce post-completion marker) and job-ID-aware launcher/state
//   protocol (`monday-jobs/<jobId>.json`, `monday-jobs/active.json`) so arbitrary script stdout cannot spoof readiness
//   or acceptance, retries of active/terminal jobs never re-execute, and cancellation requires positive job ownership.
// - Produces canonical SHA-256 payload digests and artifact digests, with readback verification into Foundry records.
import { createHash, randomBytes } from 'node:crypto';
import {
  chmodSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, isAbsolute, join, sep } from 'node:path';
import { ADAPTERS, CAPABILITIES, checkAdapterVersion } from '../resources/catalogue.mjs';
import { runner } from './cli.mjs';
import {
  normalizeColabHardware, normalizeColabShape, parseSessions, parseUsage, parseVersion,
} from './colab.mjs';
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
const REMOTE_JOBS_DIR = 'monday-jobs';
const REMOTE_STATE_DIR = 'monday-jobs-state';
const REMOTE_ACTIVE_PATH = `${REMOTE_STATE_DIR}/active.json`;
const ZERO_DIGEST = '0'.repeat(64);
const REUSABLE_JOB_STATUSES = new Set(['accepted', 'running', 'succeeded', 'failed', 'canceled']);
const TERMINAL_JOB_STATUSES = new Set(['succeeded', 'failed', 'canceled']);
const ACTIVE_JOB_STATUSES = new Set(['accepted', 'running']);
const PYTHON_ERROR_RE = /(?:Traceback \(most recent call last\):|^\s*(?:[A-Za-z_][A-Za-z0-9_.]*(?:Error|Exception)|KeyboardInterrupt|SystemExit):)/m;
const TIMESTAMP_RE = /^(\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)$/;
const LAST_EXEC_AT_RE = /^(.*?)\s+at\s+(\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)$/;
const SESSION_STATUS_ROW_RE = /^\[(.+?)\]\s+[A-Za-z0-9._-]+\s+\|\s+Hardware:\s*[^|]+\|\s+Shape:\s*[^|]+\|\s+Variant:\s*\S+\s+\|\s+Status:\s*(.+?)\s*$/m;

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

function readAndVerifyLocalScript(scriptPath, { expectedDigest, requireExists = false } = {}) {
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
  const bytes = readFileSync(scriptPath);
  const digest = sha256Hex(bytes);
  if (expectedDigest && digest !== expectedDigest) {
    throw new Error(`Local script SHA-256 mismatch for ${redactOutput(scriptPath)}: expected ${expectedDigest}, got ${digest}`);
  }
  return { bytes, digest };
}

function stagingBaseDir() {
  const candidate = tmpdir();
  return LOCALFILE_RE.test(candidate) ? candidate : '/tmp';
}

async function withStagedTempDir(prefix, fn) {
  const dir = mkdtempSync(join(stagingBaseDir(), prefix));
  chmodSync(dir, 0o700);
  try {
    return await fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

async function withStagedTempFile(filename, content, fn) {
  return withStagedTempDir('monday-colab-stage-', async dir => {
    const filePath = join(dir, filename);
    writeFileSync(filePath, content, { mode: 0o600 });
    return fn(filePath);
  });
}

function buildSetupWrapper(scriptBytes, nonce) {
  const b64 = scriptBytes.toString('base64');
  return [
    'import base64, json, sys',
    `_MONDAY_NONCE = ${JSON.stringify(nonce)}`,
    `_MONDAY_SRC = base64.b64decode(${JSON.stringify(b64)}).decode("utf-8")`,
    '_MONDAY_OK = False',
    'try:',
    '    exec(compile(_MONDAY_SRC, "<monday-setup>", "exec"), {"__name__": "__main__"})',
    '    _MONDAY_OK = True',
    'except SystemExit as _e:',
    '    _code = _e.code if isinstance(_e.code, int) else (0 if _e.code is None else 1)',
    '    if _code == 0:',
    '        _MONDAY_OK = True',
    '    else:',
    '        print(f"MONDAY_SETUP_RESULT:{_MONDAY_NONCE}:" + json.dumps({"ok": False, "error": f"SystemExit({_code})"}), flush=True)',
    '        raise',
    'except BaseException as _e:',
    '    print(f"MONDAY_SETUP_RESULT:{_MONDAY_NONCE}:" + json.dumps({"ok": False, "error": f"{type(_e).__name__}: {_e}"}), flush=True)',
    '    raise',
    'if _MONDAY_OK:',
    '    print(f"MONDAY_SETUP_RESULT:{_MONDAY_NONCE}:" + json.dumps({"ok": True}), flush=True)',
    '',
  ].join('\n');
}

function buildJobLauncherWrapper(scriptBytes, { session, jobId, scriptDigest, inputDigest, nonce }) {
  const b64 = scriptBytes.toString('base64');
  const jobsDir = REMOTE_JOBS_DIR;
  const stateDir = REMOTE_STATE_DIR;
  return [
    'import base64, datetime, json, os, subprocess, sys',
    `_NONCE = ${JSON.stringify(nonce)}`,
    `_SESSION = ${JSON.stringify(session)}`,
    `_JOB_ID = ${JSON.stringify(jobId)}`,
    `_SCRIPT_DIGEST = ${JSON.stringify(scriptDigest)}`,
    `_INPUT_DIGEST = ${JSON.stringify(inputDigest)}`,
    `_JOBS_DIR = ${JSON.stringify(jobsDir)}`,
    `_STATE_DIR = ${JSON.stringify(stateDir)}`,
    `_SCRIPT_B64 = ${JSON.stringify(b64)}`,
    'os.makedirs(_JOBS_DIR, exist_ok=True)',
    'os.makedirs(_STATE_DIR, exist_ok=True)',
    '_state_path = os.path.join(_JOBS_DIR, f"{_JOB_ID}.json")',
    '_active_path = os.path.join(_STATE_DIR, "active.json")',
    '_now = lambda: datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")',
    'def _atomic_write(path, data):',
    '    tmp = f"{path}.{os.getpid()}.tmp"',
    '    with open(tmp, "w", encoding="utf-8") as _f:',
    '        json.dump(data, _f)',
    '    os.replace(tmp, path)',
    'if os.path.exists(_state_path):',
    '    with open(_state_path, "r", encoding="utf-8") as _f:',
    '        _existing = json.load(_f)',
    '    _existing["idempotentReuse"] = True',
    '    print(f"MONDAY_JOB_LAUNCHER:{_NONCE}:" + json.dumps(_existing), flush=True)',
    'else:',
    '    _script_path = os.path.join(_JOBS_DIR, f"{_JOB_ID}.script.py")',
    '    _runner_path = os.path.join(_JOBS_DIR, f"{_JOB_ID}.runner.py")',
    '    _log_path = os.path.join(_JOBS_DIR, f"{_JOB_ID}.log")',
    '    with open(_script_path, "wb") as _sf:',
    '        _sf.write(base64.b64decode(_SCRIPT_B64))',
    '    os.chmod(_script_path, 0o600)',
    '    _runner_code = (',
    '        "import datetime, json, os, subprocess, sys\\n"',
    '        "state_path, active_path, script_path, log_path, job_id, ext_id, sdig, idig, gate_fd = sys.argv[1:10]\\n"',
    '        "try:\\n"',
    '        "    gfd = int(gate_fd)\\n"',
    '        "    os.read(gfd, 1)\\n"',
    '        "    os.close(gfd)\\n"',
    '        "except Exception:\\n"',
    '        "    pass\\n"',
    '        "now = lambda: datetime.datetime.now(datetime.timezone.utc).strftime(\'%Y-%m-%dT%H:%M:%S.%fZ\')\\n"',
    '        "def write_json(path, data):\\n"',
    '        "    tmp = f\'{path}.{os.getpid()}.tmp\'\\n"',
    '        "    with open(tmp, \'w\', encoding=\'utf-8\') as f: json.dump(data, f)\\n"',
    '        "    os.replace(tmp, path)\\n"',
    '        "def read_json(path):\\n"',
    '        "    try:\\n"',
    '        "        with open(path, \'r\', encoding=\'utf-8\') as f: return json.load(f)\\n"',
    '        "    except Exception: return None\\n"',
    '        "started = now()\\n"',
    '        "rec = {\'jobId\': job_id, \'externalId\': ext_id, \'status\': \'running\', \'pid\': os.getpid(), \'scriptDigest\': sdig, \'inputDigest\': idig, \'startedAt\': started}\\n"',
    '        "write_json(state_path, rec)\\n"',
    '        "write_json(active_path, rec)\\n"',
    '        "with open(log_path, \'ab\') as lf:\\n"',
    '        "    proc = subprocess.run([sys.executable, script_path], stdout=lf, stderr=lf)\\n"',
    '        "final_status = \'succeeded\' if proc.returncode == 0 else \'failed\'\\n"',
    '        "rec[\'status\'] = final_status\\n"',
    '        "rec[\'exitCode\'] = proc.returncode\\n"',
    '        "rec[\'finishedAt\'] = now()\\n"',
    '        "cur = read_json(state_path)\\n"',
    '        "if not (isinstance(cur, dict) and cur.get(\'status\') == \'canceled\'):\\n"',
    '        "    write_json(state_path, rec)\\n"',
    '        "    act = read_json(active_path)\\n"',
    '        "    if isinstance(act, dict) and act.get(\'jobId\') == job_id:\\n"',
    '        "        write_json(active_path, rec)\\n"',
    '    )',
    '    with open(_runner_path, "w", encoding="utf-8") as _rf:',
    '        _rf.write(_runner_code)',
    '    os.chmod(_runner_path, 0o600)',
    '    _ext_id = f"{_SESSION}:{_JOB_ID}"',
    '    _started = _now()',
    '    _init = {"jobId": _JOB_ID, "externalId": _ext_id, "status": "accepted", "scriptDigest": _SCRIPT_DIGEST, "inputDigest": _INPUT_DIGEST, "startedAt": _started}',
    '    _atomic_write(_state_path, _init)',
    '    _atomic_write(_active_path, _init)',
    '    _gate_r, _gate_w = os.pipe()',
    '    try:',
    '        _proc = subprocess.Popen(',
    '            [sys.executable, _runner_path, _state_path, _active_path, _script_path, _log_path, _JOB_ID, _ext_id, _SCRIPT_DIGEST, _INPUT_DIGEST, str(_gate_r)],',
    '            start_new_session=True,',
    '            pass_fds=(_gate_r,),',
    '            stdin=subprocess.DEVNULL,',
    '            stdout=subprocess.DEVNULL,',
    '            stderr=subprocess.DEVNULL,',
    '        )',
    '    except BaseException as _err:',
    '        try: os.close(_gate_r)',
    '        except Exception: pass',
    '        try: os.close(_gate_w)',
    '        except Exception: pass',
    '        _failed = {**_init, "status": "failed", "finishedAt": _now(), "error": f"{type(_err).__name__}: {_err}"}',
    '        _atomic_write(_state_path, _failed)',
    '        try:',
    '            with open(_active_path, "r", encoding="utf-8") as _af:',
    '                _act = json.load(_af)',
    '            if isinstance(_act, dict) and _act.get("jobId") == _JOB_ID:',
    '                _atomic_write(_active_path, _failed)',
    '        except Exception:',
    '            pass',
    '        raise',
    '    try: os.close(_gate_r)',
    '    except Exception: pass',
    '    _init["pid"] = _proc.pid',
    '    try:',
    '        _atomic_write(_state_path, _init)',
    '        _atomic_write(_active_path, _init)',
    '    finally:',
    '        try: os.write(_gate_w, b"1")',
    '        except Exception: pass',
    '        try: os.close(_gate_w)',
    '        except Exception: pass',
    '    print(f"MONDAY_JOB_LAUNCHER:{_NONCE}:" + json.dumps(_init), flush=True)',
    '',
  ].join('\n');
}

function buildJobCancelWrapper({ jobId, nonce }) {
  return [
    'import datetime, errno, json, os, signal, time',
    `_NONCE = ${JSON.stringify(nonce)}`,
    `_JOB_ID = ${JSON.stringify(jobId)}`,
    `_STATE_PATH = os.path.join(${JSON.stringify(REMOTE_JOBS_DIR)}, f"{_JOB_ID}.json")`,
    `_ACTIVE_PATH = ${JSON.stringify(REMOTE_ACTIVE_PATH)}`,
    '_now = lambda: datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")',
    'def _read(path):',
    '    try:',
    '        with open(path, "r", encoding="utf-8") as f: return json.load(f)',
    '    except Exception: return None',
    'def _write(path, data):',
    '    os.makedirs(os.path.dirname(path), exist_ok=True)',
    '    tmp = f"{path}.{os.getpid()}.tmp"',
    '    with open(tmp, "w", encoding="utf-8") as f: json.dump(data, f)',
    '    os.replace(tmp, path)',
    'def _alive(pid):',
    '    try:',
    '        os.kill(pid, 0)',
    '        return True',
    '    except OSError as e:',
    '        return e.errno != errno.ESRCH',
    'def _group_alive(pid):',
    '    try:',
    '        os.killpg(pid, 0)',
    '        return True',
    '    except ProcessLookupError:',
    '        return False',
    '    except OSError as e:',
    '        return e.errno != errno.ESRCH',
    '_rec = _read(_STATE_PATH)',
    '_act = _read(_ACTIVE_PATH)',
    'if isinstance(_rec, dict) and _rec.get("status") in ("succeeded", "failed", "canceled"):',
    '    print(f"MONDAY_JOB_CANCEL:{_NONCE}:" + json.dumps({"ok": True, "status": _rec["status"], "alreadyTerminal": True}), flush=True)',
    'else:',
    '    _pid = (_rec or {}).get("pid") or ((_act or {}).get("pid") if isinstance(_act, dict) and _act.get("jobId") == _JOB_ID else None)',
    '    if isinstance(_pid, int) and _pid > 0 and (_alive(_pid) or _group_alive(_pid)):',
    '        for _sig in (signal.SIGTERM, signal.SIGKILL):',
    '            try: os.killpg(_pid, _sig)',
    '            except Exception:',
    '                try: os.kill(_pid, _sig)',
    '                except Exception: pass',
    '            for _ in range(15):',
    '                if not (_alive(_pid) or _group_alive(_pid)): break',
    '                time.sleep(0.05)',
    '            if not (_alive(_pid) or _group_alive(_pid)): break',
    '        if _alive(_pid) or _group_alive(_pid):',
    '            print(f"MONDAY_JOB_CANCEL:{_NONCE}:" + json.dumps({"ok": False, "error": f"runner process group {_pid} still alive"}), flush=True)',
    '            raise SystemExit(0)',
    '    _latest = _read(_STATE_PATH) or (_rec if isinstance(_rec, dict) else {"jobId": _JOB_ID})',
    '    if _latest.get("status") in ("succeeded", "failed"):',
    '        print(f"MONDAY_JOB_CANCEL:{_NONCE}:" + json.dumps({"ok": True, "status": _latest["status"], "alreadyTerminal": True}), flush=True)',
    '    else:',
    '        _canceled = {**_latest, "jobId": _JOB_ID, "status": "canceled", "finishedAt": _now()}',
    '        _write(_STATE_PATH, _canceled)',
    '        _act_now = _read(_ACTIVE_PATH)',
    '        if isinstance(_act_now, dict) and _act_now.get("jobId") == _JOB_ID:',
    '            _write(_ACTIVE_PATH, _canceled)',
    '        print(f"MONDAY_JOB_CANCEL:{_NONCE}:" + json.dumps({"ok": True, "status": "canceled"}), flush=True)',
    '',
  ].join('\n');
}

function hasPythonExecutionError(stderr, stdout = '') {
  return PYTHON_ERROR_RE.test(String(stderr ?? '')) || /Traceback \(most recent call last\):/.test(String(stdout ?? ''));
}

function parseMarkerJson(text, prefix, nonce) {
  const lines = String(text ?? '').split('\n');
  let found;
  for (const line of lines) {
    const trimmed = line.trim();
    if (nonce) {
      const tag = `${prefix}:${nonce}:`;
      if (!trimmed.startsWith(tag)) continue;
      try { found = JSON.parse(trimmed.slice(tag.length)); } catch { return { invalid: true }; }
    } else if (trimmed.startsWith(`${prefix}:`)) {
      const rest = trimmed.slice(prefix.length + 1);
      const sepIdx = rest.indexOf(':');
      if (sepIdx === -1) continue;
      try { found = JSON.parse(rest.slice(sepIdx + 1)); } catch { return { invalid: true }; }
    }
  }
  return found;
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
      if (input.jobId !== undefined && !JOB_RE.test(input.jobId ?? '')) throw new Error('Invalid jobId');
      return { session: input.session, ...(input.jobId ? { jobId: input.jobId } : {}) };
    case 'CollectArtifacts': {
      if (!Array.isArray(input.paths) || !input.paths.length || input.paths.length > 50) {
        throw new Error('CollectArtifacts requires 1..50 relative paths');
      }
      for (const path of input.paths) assertRelativePath(path);
      if (!input.expectedDigests || typeof input.expectedDigests !== 'object' || Array.isArray(input.expectedDigests)) {
        throw new Error('CollectArtifacts requires expectedDigests declaring a SHA-256 digest for every requested path');
      }
      const expectedDigests = {};
      for (const path of input.paths) {
        if (!Object.hasOwn(input.expectedDigests, path) || !SHA256_RE.test(input.expectedDigests[path] ?? '')) {
          throw new Error(`CollectArtifacts has no declared SHA-256 digest for ${redactOutput(path)}`);
        }
        expectedDigests[path] = input.expectedDigests[path];
      }
      return { session: input.session, paths: [...input.paths], expectedDigests };
    }
    case 'CancelComputeJob':
      if (!JOB_RE.test(input.jobId ?? '')) throw new Error('CancelComputeJob requires a valid jobId');
      return { session: input.session, jobId: input.jobId };
    case 'ReleaseCompute':
      return { session: input.session };
    default:
      throw new Error(`Unsupported Colab compute operation: ${operation}`);
  }
}

const parseField = (text, label) => new RegExp(`^\\s*${label}:\\s*(.+?)\\s*$`, 'mi').exec(String(text ?? ''))?.[1];

/**
 * Parses `colab status -s <session>` output for both pinned `colab` v0.8.0 format:
 *   `[session] endpoint | Hardware: T4 | Shape: Standard | Variant: GPU | Status: IDLE`
 *   `[session] endpoint | Hardware: T4 | Shape: High-RAM | Variant: GPU | Status: BUSY (exec(/tmp/job.py))`
 *   `  Last Execution: /tmp/job.py at 2026-12-07 01:00:00`
 * and structured key-value lines (`Status: ...`, `Last execution: ...`, `Job: ...`).
 * Never fabricates a timestamp or returns a filename as `lastExecutionAt`.
 */
export function parseStatusOutput(text) {
  const raw = String(text ?? '');
  let status;
  let runningDetail;

  const rowMatch = SESSION_STATUS_ROW_RE.exec(raw);
  if (rowMatch) {
    const rawStatus = rowMatch[2].trim();
    if (/^IDLE$/i.test(rawStatus)) {
      status = 'idle';
    } else {
      const busyMatch = /^BUSY(?:\s*\((.*)\))?$/i.exec(rawStatus);
      if (busyMatch) {
        status = 'running';
        if (busyMatch[1]?.trim()) runningDetail = busyMatch[1].trim();
      } else {
        status = rawStatus.toLowerCase();
      }
    }
  } else {
    const fieldStatus = parseField(raw, 'Status');
    if (fieldStatus) {
      if (/^IDLE$/i.test(fieldStatus)) {
        status = 'idle';
      } else {
        const busyMatch = /^BUSY(?:\s*\((.*)\))?$/i.exec(fieldStatus);
        if (busyMatch) {
          status = 'running';
          if (busyMatch[1]?.trim()) runningDetail = busyMatch[1].trim();
        } else {
          status = fieldStatus.toLowerCase();
        }
      }
    }
  }

  let lastExecutionAt;
  let lastExecutionFile;
  const rawLastExec = parseField(raw, 'Last execution');
  if (rawLastExec) {
    const atMatch = LAST_EXEC_AT_RE.exec(rawLastExec);
    if (atMatch) {
      lastExecutionFile = atMatch[1].replace(/\s*\|\s*Cell:.*$/, '').trim() || undefined;
      lastExecutionAt = atMatch[2].trim();
    } else if (TIMESTAMP_RE.test(rawLastExec)) {
      lastExecutionAt = rawLastExec.trim();
    }
  }

  const jobId = parseField(raw, 'Job');
  return {
    status,
    lastExecutionAt,
    ...(lastExecutionFile ? { lastExecutionFile } : {}),
    ...(runningDetail ? { runningDetail } : {}),
    jobId,
  };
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
  allowFixtureStdoutDigest = false,
} = {}) {
  const isLiveTransport = !exec;
  if (isLiveTransport && allowFixtureStdoutDigest) {
    throw new Error('allowFixtureStdoutDigest is forbidden on live Colab transport');
  }
  const run = runner(ADAPTERS.colab.program, COLAB_COMPUTE_COMMANDS, exec ? { exec } : {});
  const cfg = `--config=${config}`;
  const call = async (args, commands, { recordOnFailure = true } = {}) => {
    const res = await run(args);
    const cleanOut = redactOutput(res.stdout);
    const cleanErr = redactOutput(res.stderr);
    const outSha = sha256Hex(cleanOut);
    if (res.exitCode === 0 || recordOnFailure) {
      commands.push({ command: res.command, exitCode: res.exitCode, sha256: outSha });
    }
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

  /**
   * Probes a remote launcher state JSON file (`monday-jobs/<jobId>.json` or `monday-jobs/active.json`)
   * using `colab download` (Contents API, works even while the kernel is BUSY).
   */
  async function readRemoteJobState(session, remoteRelPath, commands) {
    return withStagedTempDir('monday-colab-probe-', async dir => {
      const localTarget = join(dir, 'state.json');
      const res = await call([cfg, '--auth=adc', 'download', '-s', session, remoteRelPath, localTarget], commands, { recordOnFailure: false });
      if (res.exitCode !== 0) return undefined;
      let st;
      try { st = lstatSync(localTarget); } catch { return undefined; }
      if (st.isSymbolicLink() || !st.isFile()) return undefined;
      try {
        const parsed = JSON.parse(readFileSync(localTarget, 'utf8'));
        return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : undefined;
      } catch {
        return undefined;
      }
    });
  }

  const ops = {
    async AllocateCompute(rawInput) {
      const { session, accelerator, highMemory } = validateColabInput('AllocateCompute', rawInput);
      const commands = [];
      const versionCheck = await requireVerifiedCli(commands);
      const observedAt = now();
      const expectedHardware = normalizeColabHardware(accelerator);
      const expectedShape = highMemory ? 'HIGHMEM' : 'STANDARD';

      const before = await call([cfg, '--auth=adc', 'sessions'], commands);
      if (before.exitCode !== 0) throw new Error(`colab sessions failed: ${before.stderr}`);
      const existing = parseSessions(before.stdout).find(s => s.name === session);
      if (existing) {
        const actualHardware = normalizeColabHardware(existing.hardware);
        const actualShape = normalizeColabShape(existing.shape);
        if (actualHardware !== expectedHardware || actualShape !== expectedShape) {
          throw new Error(`Existing session ${session} has hardware ${existing.hardware}/${existing.shape}, expected ${accelerator}/${expectedShape}`);
        }
        const receipt = buildReceipt({
          operation: 'AllocateCompute', session, externalId: existing.endpoint, status: 'allocated', observedAt, commands, versionCheck,
          details: { endpoint: existing.endpoint, accelerator: actualHardware, shape: actualShape, idempotentReuse: true },
        });
        return { endpoint: existing.endpoint, accelerator: actualHardware, shape: actualShape, receipt };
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
      const verifiedHardware = verified ? normalizeColabHardware(verified.hardware) : undefined;
      const verifiedShape = verified ? normalizeColabShape(verified.shape) : undefined;
      if (!verified || verifiedHardware !== expectedHardware || verifiedShape !== expectedShape) {
        throw new Error(`Allocation readback verification failed for session ${session}`);
      }
      const receipt = buildReceipt({
        operation: 'AllocateCompute', session, externalId: verified.endpoint, status: 'allocated', observedAt, commands, versionCheck,
        details: { endpoint: verified.endpoint, accelerator: verifiedHardware, shape: verifiedShape },
      });
      return { endpoint: verified.endpoint, accelerator: verifiedHardware, shape: verifiedShape, receipt };
    },

    async PrepareResearchEnvironment(rawInput) {
      const { session, environmentSpecId, lockfileDigest, scriptPath } = validateColabInput('PrepareResearchEnvironment', rawInput);
      const localScript = readAndVerifyLocalScript(scriptPath, { requireExists: requireLocalScripts });
      const commands = [];
      const versionCheck = await requireVerifiedCli(commands);
      const observedAt = now();

      const executeSetup = async (execFilePath, nonce) => {
        const prepared = await call([
          cfg, '--auth=adc', 'exec', '-s', session, '-f', execFilePath,
          '--env', `MONDAY_ENV_SPEC=${environmentSpecId}`,
          '--env', `MONDAY_LOCKFILE_DIGEST=${lockfileDigest}`,
        ], commands);
        if (prepared.exitCode !== 0) throw new Error(`PrepareResearchEnvironment failed: ${prepared.stderr}`);
        if (hasPythonExecutionError(prepared.stderr, prepared.stdout)) {
          throw new Error(`PrepareResearchEnvironment script raised a Python exception: ${prepared.stderr || 'traceback detected'}`);
        }
        const marker = parseMarkerJson(prepared.stdout, 'MONDAY_SETUP_RESULT', nonce);
        if (nonce) {
          if (!marker || marker.invalid || marker.ok !== true) {
            throw new Error(`PrepareResearchEnvironment did not emit a verified post-completion success marker${marker?.error ? `: ${marker.error}` : ''}`);
          }
        } else {
          const mockStatus = (parseField(prepared.stdout, 'Setup status') ?? '').toLowerCase();
          const hasMarkerOk = Boolean(marker && !marker.invalid && marker.ok === true);
          if (marker?.ok === false || mockStatus === 'failed' || mockStatus === 'error') {
            throw new Error(`PrepareResearchEnvironment reported failure: ${marker?.error ?? mockStatus}`);
          }
          if (!hasMarkerOk && mockStatus !== 'ready' && mockStatus !== 'ok' && mockStatus !== 'succeeded') {
            throw new Error('PrepareResearchEnvironment did not emit a post-completion success status');
          }
        }
        const environmentDigest = parseField(prepared.stdout, 'Environment digest');
        if (!SHA256_RE.test(environmentDigest ?? '') || environmentDigest !== lockfileDigest) {
          throw new Error(`Environment digest mismatch for ${session}: expected ${lockfileDigest}, got ${environmentDigest ?? 'missing'}`);
        }
        const receipt = buildReceipt({
          operation: 'PrepareResearchEnvironment', session, externalId: `${session}:${environmentSpecId}`,
          status: 'ready', observedAt, commands, versionCheck, details: { environmentSpecId, environmentDigest },
        });
        return { environmentDigest, receipt };
      };

      if (localScript) {
        const nonce = randomBytes(16).toString('hex');
        const wrapperSource = buildSetupWrapper(localScript.bytes, nonce);
        return withStagedTempFile('setup-wrapper.py', wrapperSource, stagedPath => executeSetup(stagedPath, nonce));
      }
      return executeSetup(scriptPath, undefined);
    },

    async SubmitComputeJob(rawInput) {
      const { session, jobId, scriptPath, scriptDigest, inputDigest } = validateColabInput('SubmitComputeJob', rawInput);
      const localScript = readAndVerifyLocalScript(scriptPath, { expectedDigest: scriptDigest, requireExists: requireLocalScripts });
      const commands = [];
      const versionCheck = await requireVerifiedCli(commands);
      const observedAt = now();

      const statusRes = await call([cfg, '--auth=adc', 'status', '-s', session], commands);
      const current = statusRes.exitCode === 0 ? parseStatusOutput(statusRes.stdout) : {};

      // Check authoritative existing job record (both active AND terminal jobs deduplicate without re-executing!).
      const remoteJobState = current.jobId === jobId
        ? { jobId: current.jobId, status: current.status, externalId: `${session}:${jobId}`, fromSessionStatus: true }
        : await readRemoteJobState(session, `${REMOTE_JOBS_DIR}/${jobId}.json`, commands);

      const assertReuseDigestsMatch = (record, sourceLabel) => {
        if (record.fromSessionStatus) return;
        if (record.scriptDigest !== scriptDigest || record.inputDigest !== inputDigest) {
          throw new Error(
            `Job ${jobId} already exists (${sourceLabel}, status ${record.status}) with different scriptDigest/inputDigest; refusing to reuse under mismatched digests`,
          );
        }
      };

      if (remoteJobState && remoteJobState.jobId === jobId && REUSABLE_JOB_STATUSES.has(remoteJobState.status)) {
        assertReuseDigestsMatch(remoteJobState, 'remote job state');
        const externalId = typeof remoteJobState.externalId === 'string' && remoteJobState.externalId.trim()
          ? remoteJobState.externalId.trim()
          : `${session}:${jobId}`;
        const receipt = buildReceipt({
          operation: 'SubmitComputeJob', session, externalId, status: remoteJobState.status, observedAt, commands, versionCheck,
          details: { jobId, scriptDigest, inputDigest, idempotentReuse: true },
        });
        return { status: remoteJobState.status, receipt };
      }

      // Guard against clobbering a different active job running on the same session.
      const activeJobState = current.jobId
        ? { jobId: current.jobId, status: current.status }
        : await readRemoteJobState(session, REMOTE_ACTIVE_PATH, commands);
      if (activeJobState?.jobId && activeJobState.jobId !== jobId && ACTIVE_JOB_STATUSES.has(activeJobState.status)) {
        throw new Error(`Cannot submit job ${jobId} on ${session}: another job (${activeJobState.jobId}) is currently ${activeJobState.status}`);
      }

      const executeSubmit = async (execFilePath, nonce) => {
        const submitted = await call([
          cfg, '--auth=adc', 'exec', '-s', session, '-f', execFilePath,
          '--env', `MONDAY_JOB_ID=${jobId}`,
          '--env', `MONDAY_SCRIPT_DIGEST=${scriptDigest}`,
          '--env', `MONDAY_INPUT_DIGEST=${inputDigest}`,
        ], commands);
        if (submitted.exitCode !== 0) throw new Error(`SubmitComputeJob failed: ${submitted.stderr}`);
        if (hasPythonExecutionError(submitted.stderr, submitted.stdout)) {
          throw new Error(`SubmitComputeJob launcher raised a Python exception: ${submitted.stderr || 'traceback detected'}`);
        }

        if (nonce) {
          const launcher = parseMarkerJson(submitted.stdout, 'MONDAY_JOB_LAUNCHER', nonce);
          if (!launcher || launcher.invalid || launcher.jobId !== jobId || !REUSABLE_JOB_STATUSES.has(launcher.status)) {
            throw new Error(`SubmitComputeJob did not receive an authoritative launcher status for ${jobId}`);
          }
          if (launcher.idempotentReuse) assertReuseDigestsMatch(launcher, 'launcher state');
          const externalId = typeof launcher.externalId === 'string' && launcher.externalId.trim()
            ? launcher.externalId.trim()
            : `${session}:${jobId}`;
          const receipt = buildReceipt({
            operation: 'SubmitComputeJob', session, externalId, status: launcher.status, observedAt, commands, versionCheck,
            details: {
              jobId, scriptDigest, inputDigest,
              ...(launcher.idempotentReuse ? { idempotentReuse: true } : {}),
            },
          });
          return { status: launcher.status, receipt };
        }

        const launcher = parseMarkerJson(submitted.stdout, 'MONDAY_JOB_LAUNCHER');
        if (launcher && !launcher.invalid && launcher.jobId === jobId && REUSABLE_JOB_STATUSES.has(launcher.status)) {
          if (launcher.idempotentReuse) assertReuseDigestsMatch(launcher, 'launcher state');
          const externalId = typeof launcher.externalId === 'string' && launcher.externalId.trim()
            ? launcher.externalId.trim()
            : `${session}:${jobId}`;
          const receipt = buildReceipt({
            operation: 'SubmitComputeJob', session, externalId, status: launcher.status, observedAt, commands, versionCheck,
            details: { jobId, scriptDigest, inputDigest, ...(launcher.idempotentReuse ? { idempotentReuse: true } : {}) },
          });
          return { status: launcher.status, receipt };
        }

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
      };

      if (localScript) {
        const nonce = randomBytes(16).toString('hex');
        const launcherSource = buildJobLauncherWrapper(localScript.bytes, {
          session, jobId, scriptDigest, inputDigest, nonce,
        });
        return withStagedTempFile('job-launcher.py', launcherSource, stagedPath => executeSubmit(stagedPath, nonce));
      }
      return executeSubmit(scriptPath, undefined);
    },

    async ReadComputeJobStatus(rawInput) {
      const { session, jobId } = validateColabInput('ReadComputeJobStatus', rawInput);
      const commands = [];
      await requireVerifiedCli(commands);

      const sessionsRes = await call([cfg, '--auth=adc', 'sessions'], commands);
      if (sessionsRes.exitCode !== 0) return { status: 'unknown' };
      const present = parseSessions(sessionsRes.stdout).some(s => s.name === session);
      if (!present) return { status: 'unknown' };

      const statusRes = await call([cfg, '--auth=adc', 'status', '-s', session], commands);
      await call([cfg, '--auth=adc', 'log', '-s', session], commands);
      if (statusRes.exitCode !== 0) return { status: 'unknown' };
      const parsed = parseStatusOutput(statusRes.stdout);

      const remoteState = jobId
        ? await readRemoteJobState(session, `${REMOTE_JOBS_DIR}/${jobId}.json`, commands)
        : (!parsed.jobId ? await readRemoteJobState(session, REMOTE_ACTIVE_PATH, commands) : undefined);

      if (remoteState && typeof remoteState.status === 'string' && (!jobId || remoteState.jobId === jobId)) {
        const observedTime = remoteState.finishedAt ?? remoteState.startedAt ?? parsed.lastExecutionAt;
        return {
          status: remoteState.status.toLowerCase(),
          ...(remoteState.jobId ? { jobId: remoteState.jobId } : {}),
          ...(observedTime ? { lastExecutionAt: observedTime } : {}),
        };
      }

      if (jobId) {
        if (parsed.jobId === jobId) {
          return {
            status: parsed.status ?? 'unknown',
            jobId: parsed.jobId,
            ...(parsed.lastExecutionAt ? { lastExecutionAt: parsed.lastExecutionAt } : {}),
          };
        }
        return { status: 'unknown' };
      }

      return {
        status: parsed.status ?? 'unknown',
        ...(parsed.jobId ? { jobId: parsed.jobId } : {}),
        ...(parsed.lastExecutionAt ? { lastExecutionAt: parsed.lastExecutionAt } : {}),
      };
    },

    async CollectArtifacts(rawInput) {
      const { session, paths, expectedDigests } = validateColabInput('CollectArtifacts', rawInput);
      const commands = [];
      const versionCheck = await requireVerifiedCli(commands);
      const observedAt = now();
      const artifacts = [];

      for (const relPath of paths) {
        if (!expectedDigests || !Object.hasOwn(expectedDigests, relPath)) {
          throw new Error(`CollectArtifacts has no declared SHA-256 digest for ${redactOutput(relPath)}`);
        }
        const localTarget = prepareConfinedArtifactTarget(artifactDir, relPath);
        const res = await call([cfg, '--auth=adc', 'download', '-s', session, relPath, localTarget], commands);
        if (res.exitCode !== 0) throw new Error(`CollectArtifacts failed for ${relPath}: ${res.stderr}`);
        const safeLocalPath = resolveConfinedArtifactFile(artifactDir, relPath);
        let digest;
        if (safeLocalPath) {
          digest = sha256Hex(readFileSync(safeLocalPath));
        } else if (!isLiveTransport && allowFixtureStdoutDigest) {
          digest = parseField(res.stdout, 'SHA256');
        } else {
          throw new Error(`CollectArtifacts expected downloaded file at confined local path for ${redactOutput(relPath)}, but no file was created`);
        }
        if (!SHA256_RE.test(digest ?? '')) {
          throw new Error(`CollectArtifacts could not verify SHA-256 digest for ${relPath}`);
        }
        if (expectedDigests[relPath] !== digest) {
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
      if (before.exitCode !== 0) {
        throw new Error(`CancelComputeJob status lookup failed for ${session}; refusing to restart kernel: ${before.stderr}`);
      }
      const beforeParsed = parseStatusOutput(before.stdout);
      const remoteJobState = beforeParsed.jobId
        ? undefined
        : await readRemoteJobState(session, `${REMOTE_JOBS_DIR}/${jobId}.json`, commands);
      const remoteActiveState = beforeParsed.jobId
        ? undefined
        : await readRemoteJobState(session, REMOTE_ACTIVE_PATH, commands);

      const matchedTerminal = (remoteJobState?.jobId === jobId && TERMINAL_JOB_STATUSES.has(remoteJobState.status))
        || (beforeParsed.jobId === jobId && TERMINAL_JOB_STATUSES.has(beforeParsed.status))
        || (!beforeParsed.jobId && !remoteJobState && beforeParsed.status === 'canceled');

      if (matchedTerminal) {
        const runtimeStatus = remoteJobState?.status ?? beforeParsed.status;
        const receipt = buildReceipt({
          operation: 'CancelComputeJob', session, externalId: `${session}:${jobId}`, status: 'canceled', observedAt, commands, versionCheck,
          details: { jobId, runtimeStatus, idempotentNoop: true },
        });
        return { receipt };
      }

      const activeOwner = remoteActiveState?.jobId ?? beforeParsed.jobId;
      const activeStatus = remoteActiveState?.status ?? beforeParsed.status;

      // If runtime is idle and no active job is running (and no conflicting job ID), treat as safe idempotent no-op.
      if (beforeParsed.status === 'idle' && (!remoteActiveState || !ACTIVE_JOB_STATUSES.has(remoteActiveState.status))) {
        if (beforeParsed.jobId && beforeParsed.jobId !== jobId) {
          throw new Error(`CancelComputeJob refused for ${jobId} on ${session}: status names different job ${beforeParsed.jobId}`);
        }
        const receipt = buildReceipt({
          operation: 'CancelComputeJob', session, externalId: `${session}:${jobId}`, status: 'canceled', observedAt, commands, versionCheck,
          details: { jobId, runtimeStatus: 'idle', idempotentNoop: true },
        });
        return { receipt };
      }

      // Require positive authoritative ownership match before restarting the kernel!
      if (!ACTIVE_JOB_STATUSES.has(activeStatus) || activeOwner !== jobId) {
        throw new Error(`CancelComputeJob refused for ${jobId} on ${session}: authoritative active execution is ${activeOwner ?? 'unknown'} (status ${activeStatus ?? 'unknown'}); kernel was not restarted`);
      }

      const restarted = await call([cfg, '--auth=adc', 'restart-kernel', '-s', session], commands);
      if (restarted.exitCode !== 0) throw new Error(`CancelComputeJob restart-kernel failed: ${restarted.stderr}`);
      const after = await call([cfg, '--auth=adc', 'status', '-s', session], commands);
      const afterStatus = after.exitCode === 0 ? parseStatusOutput(after.stdout).status : undefined;
      if (afterStatus !== 'idle') {
        throw new Error(`CancelComputeJob readback expected idle runtime, got ${afterStatus ?? 'unknown'}`);
      }

      // When the job is managed by our remote launcher protocol, confirm the detached runner process
      // has terminated and settle both per-job and active records to terminal `canceled` before issuing receipt.
      let settledStatus = 'canceled';
      if (remoteJobState || remoteActiveState) {
        const cancelNonce = randomBytes(16).toString('hex');
        const cancelScript = buildJobCancelWrapper({ jobId, nonce: cancelNonce });
        const settleRes = await withStagedTempFile('cancel-job.py', cancelScript, stagedCancel => call([
          cfg, '--auth=adc', 'exec', '-s', session, '-f', stagedCancel,
          '--env', `MONDAY_JOB_ID=${jobId}`,
          '--env', `MONDAY_SCRIPT_DIGEST=${ZERO_DIGEST}`,
          '--env', `MONDAY_INPUT_DIGEST=${ZERO_DIGEST}`,
        ], commands));
        if (settleRes.exitCode !== 0 || hasPythonExecutionError(settleRes.stderr, settleRes.stdout)) {
          throw new Error(`CancelComputeJob failed to settle remote runner state for ${jobId}: ${settleRes.stderr || 'execution error'}`);
        }
        const settled = parseMarkerJson(settleRes.stdout, 'MONDAY_JOB_CANCEL', cancelNonce);
        if (!settled || settled.invalid || settled.ok !== true || !TERMINAL_JOB_STATUSES.has(settled.status)) {
          throw new Error(`CancelComputeJob could not confirm runner termination for ${jobId}${settled?.error ? `: ${settled.error}` : ''}`);
        }
        settledStatus = settled.status;
      }

      const receipt = buildReceipt({
        operation: 'CancelComputeJob', session, externalId: `${session}:${jobId}`, status: settledStatus, observedAt, commands, versionCheck,
        details: { jobId, runtimeStatus: afterStatus, settledStatus },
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
