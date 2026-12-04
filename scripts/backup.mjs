// Backs up the whole ledger, and proves each backup by restoring it into a throwaway database that has
// no network. A file that was not proven never gets the name of a backup.
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { chmodSync, closeSync, mkdirSync, openSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { isDeepStrictEqual } from 'node:util';
import { PINNED } from './verify-vendor.mjs';

const FORMAT = 'monday-ledger-backup-v1';
// Ledgers from before the engine was recorded in them were all written by the first pinned build.
const FIRST_ENGINE = 'fcc8114c464f9657553044af38234d7b086d91a9cadd40d869e15869a0733534';
const PSQL = ['psql', '-qAtX', '-U', 'postgres', '-d', 'monday', '-v', 'ON_ERROR_STOP=1'];
// One line per table: its name, how many rows, and a digest of them in a fixed order and spelling.
const CONTENT = `
SET timezone='UTC'; SET datestyle='ISO'; SET extra_float_digits=3; SET bytea_output='hex'; SET row_security=off;
SELECT format('SELECT %L, count(*), coalesce(md5(string_agg(md5(t::text), '''' ORDER BY md5(t::text))), '''') FROM %I.%I t', schemaname || '.' || tablename, schemaname, tablename)
FROM pg_tables WHERE schemaname NOT IN ('pg_catalog', 'information_schema') ORDER BY 1 \\gexec
`;
const tables = lines => Object.fromEntries(lines.filter(Boolean).map(line => line.split('|')).map(([table, rows, digest]) => [table, [Number(rows), digest]]));
const sha256 = bytes => createHash('sha256').update(bytes).digest('hex');
const noteOf = file => file.replace(/\.dump$/, '.json');

function docker(args, { input, stdin = input === undefined ? 'ignore' : 'pipe', stdout = 'pipe' } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn('docker', args, { stdio: [stdin, stdout, 'pipe'] });
    let out = '', said = '';
    child.stdout?.setEncoding('utf8').on('data', text => { out += text; });
    child.stderr.setEncoding('utf8').on('data', text => { said += text; });
    child.on('error', reject);
    child.on('close', code => code === 0 ? resolve(out) : reject(new Error(`docker ${args.join(' ')}: ${said.trim()}`)));
    if (input !== undefined) child.stdin.end(input);
  });
}

async function engineOf(container) {
  const said = await docker(['exec', container, ...PSQL, '-c', "SELECT obj_description('eigos_monday'::regnamespace)"]);
  return said.match(/^engine ([a-f0-9]{64})$/m)?.[1] ?? FIRST_ENGINE;
}

const content = async container => tables((await docker(['exec', '-i', container, ...PSQL], { input: CONTENT })).split('\n'));

async function load(container, file) {
  const stdin = openSync(file, 'r');
  try {
    await docker(['exec', '-i', container, 'pg_restore', '-U', 'postgres', '-d', 'monday', '--clean', '--if-exists', '--exit-on-error', '--single-transaction'], { stdin });
  } finally { closeSync(stdin); }
}

/** Dumps the ledger and describes its content, both from one snapshot, so writers may go on. */
async function dump(container, file) {
  const session = spawn('docker', ['exec', '-i', container, ...PSQL], { stdio: ['pipe', 'pipe', 'pipe'] });
  let said = '';
  session.stderr.setEncoding('utf8').on('data', text => { said += text; });
  const lines = createInterface({ input: session.stdout })[Symbol.asyncIterator]();
  try {
    session.stdin.write('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\nSELECT pg_export_snapshot();\n');
    const snapshot = (await lines.next()).value;
    if (!snapshot) throw new Error(`The database did not export a snapshot: ${said.trim()}`);
    const stdout = openSync(file, 'wx', 0o600);
    try {
      await docker(['exec', container, 'pg_dump', '-U', 'postgres', '-d', 'monday', '--format=custom', `--snapshot=${snapshot}`], { stdout });
    } finally { closeSync(stdout); }
    session.stdin.end(CONTENT + 'COMMIT;\n');
    const rest = [];
    for (let line; !(line = await lines.next()).done;) rest.push(line.value);
    return tables(rest);
  } finally { session.kill(); }
}

/** What the file restores to, in a database that exists only for this question. */
async function restored(image, file) {
  const name = `monday-foundry-proof-${randomBytes(6).toString('hex')}`;
  await docker(['run', '--detach', '--rm', '--name', name, '--network', 'none', '--read-only', '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges',
    '--user', '999:999', '--memory', '768m', '--pids-limit', '200', '--shm-size', '128m', '--tmpfs', '/tmp', '--tmpfs', '/var/run/postgresql:uid=999,gid=999,mode=0775',
    '--env', 'POSTGRES_HOST_AUTH_METHOD=trust', '--env', 'POSTGRES_DB=monday', image]);
  try {
    // The address answers only after first-time setup has finished.
    const ready = () => docker(['exec', name, 'pg_isready', '-q', '-h', '127.0.0.1', '-U', 'postgres', '-d', 'monday']).then(() => true, () => false);
    for (let left = 240; !await ready(); left -= 1) {
      if (!left) throw new Error('The throwaway database did not start');
      await delay(250);
    }
    await docker(['exec', '-i', name, ...PSQL], { input: 'CREATE ROLE monday_admin BYPASSRLS; CREATE ROLE monday_runtime NOBYPASSRLS;' });
    await load(name, file);
    return await content(name);
  } finally { await docker(['rm', '--force', '--volumes', name]).catch(() => {}); }
}

/** `last` is for a ledger that is about to be replaced: nothing may be written after its backup. */
export async function backup(env, { last = false } = {}) {
  const { Id: container, Config: { Image: image } } = env.postgres();
  if (last) env.quiesce();
  const folder = `${env.backups}/${env.project}`;
  mkdirSync(folder, { recursive: true, mode: 0o700 });
  chmodSync(folder, 0o700);
  const createdAt = new Date().toISOString();
  const base = `${folder}/${createdAt.replace(/[-:.]/g, '')}-${randomBytes(3).toString('hex')}`, partial = `${base}.partial`;
  try {
    const recorded = await dump(container, partial);
    if (!isDeepStrictEqual(await restored(image, partial), recorded)) throw new Error('The backup did not restore to the same content');
    const note = { format: FORMAT, project: env.project, createdAt, sha256: sha256(readFileSync(partial)), engine: await engineOf(container), commit: env.served()?.commit, content: recorded };
    writeFileSync(`${base}.json`, JSON.stringify(note, null, 1) + '\n', { mode: 0o600, flag: 'wx' });
    renameSync(partial, `${base}.dump`);
    return { file: `${base}.dump`, proven: true, objects: recorded['eigos_monday.objects']?.[0] ?? 0 };
  } catch (error) {
    if (last) env.resume();
    throw error;
  } finally { rmSync(partial, { force: true }); }
}

/** Replaces the ledger with a backup, after backing up what it replaces. */
export async function restore(env, file, { quiet = false } = {}) {
  const note = JSON.parse(readFileSync(noteOf(file), 'utf8'));
  if (note.format !== FORMAT || sha256(readFileSync(file)) !== note.sha256) throw new Error(`${file} does not match its record`);
  if (note.engine !== PINNED.sha256) throw new Error(`${file} was written by another engine build. Restore it at commit ${note.commit ?? 'unknown'}, then upgrade.`);
  const replaced = await env.hasLedger() ? await backup(env, { last: true }) : undefined;
  try {
    env.compose(['down', '--volumes'], { quiet });
    await env.prepare();
    const { Id: container } = env.postgres();
    await load(container, file);
    if (!isDeepStrictEqual(await content(container), note.content)) throw new Error('The ledger does not hold what the backup recorded');
    // A restored ledger is served by the Solution that served it before, V2 included.
    await env.up({ quiet, solution: env.servedSolution() });
  } catch (error) {
    if (replaced) error.message += `\nThe ledger it was replacing is kept in ${replaced.file}`;
    throw error;
  }
  return { replaced: replaced?.file };
}
