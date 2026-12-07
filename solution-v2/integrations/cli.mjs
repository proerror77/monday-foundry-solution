// A CLI adapter runs only commands on its list, as argument lists, never through a shell. A value in a command is
// checked against the kind of value it stands for, so no value can add a flag or another command.
import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';

/** What each `{name}` in a command may be. */
export const VALUES = {
  project: '[a-z][a-z0-9-]{4,28}[a-z0-9]',
  region: '[a-z]+-[a-z]+[0-9]+',
  zones: '[a-z]+-[a-z]+[0-9]+-[a-z](?: [a-z]+-[a-z]+[0-9]+-[a-z])*',
  billing: '[0-9A-F]{6}-[0-9A-F]{6}-[0-9A-F]{6}',
  config: '/[A-Za-z0-9._/-]{1,200}',
  session: '[a-z0-9][a-z0-9-]{0,39}',
  gpu: '(?:T4|L4|G4|H100|A100)',
  tpu: '(?:V5E1|V6E1)',
  job: '[A-Za-z0-9][A-Za-z0-9._-]{0,63}',
  digest: '[a-f0-9]{64}',
  envspec: '[A-Za-z0-9][A-Za-z0-9._:/-]{0,119}',
  relpath: '[A-Za-z0-9][A-Za-z0-9._/-]{0,180}',
  localdir: '/[A-Za-z0-9._/-]{1,200}',
  localfile: '/[A-Za-z0-9._/-]{1,240}',
  aliyunregion: '[a-z]{2}-[a-z0-9-]{2,32}',
  instancename: '[A-Za-z0-9][A-Za-z0-9._-]{0,127}',
};

const PATH_VALUES = new Set(['config', 'localdir', 'localfile', 'relpath']);
const PATH_TRAVERSAL_RE = /(?:^|\/)\.\.(?:\/|$)|\\|\0/;

const escape = text => text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
const matcher = arg => {
  const pathGroups = [];
  let groupIndex = 0;
  const re = new RegExp(`^${arg.split(/(\{[a-z]+\})/).map(part => {
    const name = /^\{([a-z]+)\}$/.exec(part)?.[1];
    if (!name) return escape(part);
    if (!VALUES[name]) throw new Error(`No kind of value is called ${name}`);
    if (PATH_VALUES.has(name)) {
      groupIndex += 1;
      pathGroups.push(groupIndex);
      return `(${VALUES[name]})`;
    }
    return `(?:${VALUES[name]})`;
  }).join('')}$`);
  return value => {
    if (typeof value !== 'string') return false;
    const m = re.exec(value);
    if (!m) return false;
    return pathGroups.every(idx => !PATH_TRAVERSAL_RE.test(m[idx]));
  };
};

/** Whether a command is one of these, word for word, with valid values. */
export function allowListed(commands) {
  const compiled = commands.map(command => command.map(matcher));
  return args => compiled.some(command => command.length === args.length && command.every((check, n) => check(args[n])));
}

/** Runs a program without a shell. A failure is an exit code, not an exception: the caller decides what it means. */
export function execute(program, args, { timeout = 120_000 } = {}) {
  return new Promise(resolve => {
    execFile(program, args, { timeout, maxBuffer: 64 << 20, encoding: 'utf8', env: { ...process.env, CLOUDSDK_CORE_DISABLE_PROMPTS: '1' } },
      (error, stdout, stderr) => resolve({ exitCode: error ? (typeof error.code === 'number' ? error.code : 1) : 0, stdout: stdout ?? '', stderr: stderr ?? '' }));
  });
}

/** A runner for one program and its list. The record of a call holds a digest of the output, never the output. */
export function runner(program, commands, { exec = execute } = {}) {
  const allowed = allowListed(commands);
  return async args => {
    if (!allowed(args)) throw new Error(`${program} ${args.slice(0, 3).join(' ')} is not on the list of commands it may run`);
    const { exitCode, stdout, stderr } = await exec(program, args);
    return { command: [program, ...args].join(' '), exitCode, stdout, stderr, sha256: createHash('sha256').update(stdout).digest('hex') };
  };
}
