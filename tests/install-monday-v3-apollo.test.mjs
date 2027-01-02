import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, truncateSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { gunzipSync, gzipSync } from 'node:zlib';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { resolveSolutionForCustomer } from '@mdn-foundry/engine/packages/runtime/solution-packages.js';
import {
  DEFAULT_V3_PACKAGE_DIR, REQUIRED_V3_PACKAGE_FILES, installMondayV3, packApolloV3Release, parseV3InstallArgs, runApolloAdapter,
} from '../scripts/install-monday-v3.mjs';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const options = { sourceSha: 'a'.repeat(40), channel: 'rc' };
const names = [
  'release.json', 'release-descriptor.json', 'solution-package.json', 'solution-overlay.json',
  'apollo-release-manifest.json', ...REQUIRED_V3_PACKAGE_FILES.map(name => `package/${name}`),
].sort();
const dir = mkdtempSync(join(tmpdir(), 'monday-v3-apollo-test-'));
let packed, archive, tar;
const records = new Map();

before(() => {
  packed = packApolloV3Release({ ...options, outDir: dir });
  archive = readFileSync(packed.archivePath);
  tar = gunzipSync(archive);
  for (let pos = 0; tar[pos];) {
    const name = tar.toString('utf8', pos, tar.indexOf(0, pos));
    const size = Number.parseInt(tar.toString('ascii', pos + 124, pos + 136), 8);
    const start = pos + 512;
    const next = start + Math.ceil(size / 512) * 512;
    records.set(name, { pos, start, size, next });
    pos = next;
  }
});
after(() => rmSync(dir, { recursive: true, force: true }));

function member(name, bytes = tar) {
  const { start, size } = records.get(name);
  return bytes.subarray(start, start + size);
}

test('Apollo archive is byte-reproducible with sorted, epoch-dated regular files', () => {
  const second = packApolloV3Release({ ...options, outDir: join(dir, 'second') });
  assert.equal(second.archiveSha256, sha(archive));
  assert.ok(readFileSync(second.archivePath).equals(archive));
  assert.equal(archive.readUInt32LE(4), 0, 'gzip mtime');
  const listing = execFileSync('tar', ['-tzf', packed.archivePath], { encoding: 'utf8' });
  assert.deepEqual(listing.trim().split('\n'), names);
  for (const { pos } of records.values()) {
    assert.equal(Number.parseInt(tar.toString('ascii', pos + 136, pos + 148), 8), 0);
    assert.equal(tar[pos + 156], 0x30);
  }
});

test('Apollo registration and native Foundry descriptor agree with the sealed package and all member bytes', () => {
  assert.deepEqual([...records.keys()], names);
  const release = JSON.parse(member('release.json'));
  assert.ok(readFileSync(packed.releaseJsonPath).equals(member('release.json')));
  assert.equal(release.kind, 'solution');
  assert.equal(release.solutionId, 'monday-v3');
  assert.equal(release.solutionVersion, packed.solutionVersion);
  assert.equal(release.channel, options.channel);
  assert.equal(release.source, options.sourceSha);
  assert.match(release.solution, /^[a-f0-9]{64}$/);
  assert.match(release.foundry.version, /^\d+\.\d+\.\d+/);
  assert.deepEqual(release.compatibility, {
    foundry: '>=0.20.2 <1.0.0', node: '>=22.13.0', postgres: '>=17.0.0', apollo: '>=0.10.0 <1.0.0',
  });
  assert.deepEqual(release.dependencies, { 'mdn-foundry': release.compatibility.foundry });
  assert.deepEqual(release.migration, { mode: 'online', reversible: false, minFromVersion: '2.5.0' });
  assert.match(packed.apolloCommands.register, /register-release --publisher-public-key=/);
  assert.match(packed.apolloCommands.registerV010, /register-release \/path\/to\/fleet\.db /);
  const payloads = names.filter(name => name !== 'release.json');
  assert.deepEqual(release.memberSha256, Object.fromEntries(payloads.map(name => [name, sha(member(name))])));
  for (const name of REQUIRED_V3_PACKAGE_FILES) {
    assert.ok(member(`package/${name}`).equals(readFileSync(join(DEFAULT_V3_PACKAGE_DIR, name))));
  }

  // Both Apollo parsers select solution-package.json first, then follow payloadFile.
  const entry = JSON.parse(member('solution-package.json'));
  assert.equal(entry.payloadFile, 'release-descriptor.json');
  const descriptor = JSON.parse(member(entry.payloadFile));
  const overlay = JSON.parse(member('solution-overlay.json'));
  assert.deepEqual(descriptor.overlay, overlay);
  const resolved = resolveSolutionForCustomer(descriptor.package, overlay);
  assert.equal(descriptor.package.packageDigest, release.digests.packageDigest);
  assert.equal(descriptor.package.solutionId, release.solutionId);
  assert.equal(descriptor.package.version, release.solutionVersion);
  assert.equal(resolved.resolvedOntologyDigest, release.ontology.digest);
  for (const d of [entry, descriptor]) {
    assert.equal(d.kind, release.kind);
    assert.equal(d.solution, release.solutionId);
    assert.equal(d.solutionVersion, release.solutionVersion);
    assert.equal(d.operation, 'install_solution'); // v0.11 maps the v0.10 name to install_solution_package.
    assert.equal(d.definitionDigest, resolved.resolvedOntologyDigest);
    assert.equal(d.overlayDigest, resolved.overlayDigest);
    assert.equal(d.overlayConfigDigest, resolved.solutionConfigDigest);
    assert.deepEqual(d.migration, release.migration);
  }
  const { manifestSha256, ...manifest } = JSON.parse(member('apollo-release-manifest.json'));
  assert.equal(digest(manifest), manifestSha256);
  assert.deepEqual(manifest.digests, release.digests);
  assert.deepEqual(manifest.compatibility, release.compatibility);
  assert.deepEqual(manifest.migration, release.migration);
});

test('pack rejects invalid release identity fields', () => {
  for (const [field, value, expected] of [
    ['channel', 'prod', /release channel/],
    ['sourceSha', 'HEAD', /source SHA/],
    ['foundryVersion', 'latest', /Foundry version/],
  ]) {
    assert.throws(() => packApolloV3Release({ ...options, outDir: dir, [field]: value }), expected);
  }
});

test('Spoke arguments and environment must agree with the release and local namespace', async () => {
  const args = ['--apollo-adapter', 'verify', 'test-site', packed.archiveSha256, packed.archivePath];
  const env = {
    MDN_PRODUCT_NAME: packed.solutionId, MDN_PRODUCT_VERSION: packed.solutionVersion,
    MDN_PRODUCT_KIND: 'solution', MDN_MIGRATION_MODE: 'online',
  };
  const opts = parseV3InstallArgs([...args, 'online', 'solution', '--dry-run'], env);
  const receipt = await runApolloAdapter(opts, { getClient: assert.fail });
  assert.equal(receipt.target, 'test-site');
  assert.equal(receipt.digest, packed.archiveSha256);
  assert.equal(receipt.installation.definitionDigest, packed.ontology.digest);
  assert.equal(receipt.installation.overlayConfigDigest, packed.digests.solutionConfigDigest);
  assert.equal(receipt.manifest.action, 'dry-run');

  assert.throws(() => parseV3InstallArgs([...args, '--pack', dir], env), /Cannot combine/);
  assert.throws(() => parseV3InstallArgs([...args, 'maintenance'], env), /online migration/);
  assert.throws(() => parseV3InstallArgs([...args, 'online', 'engine'], env), /kind solution/);
  assert.throws(() => parseV3InstallArgs(args, { MDN_PRODUCT_KIND: 'overlay' }), /kind solution/);
  assert.throws(() => parseV3InstallArgs(args, { MDN_MIGRATION_MODE: 'maintenance' }), /online migration/);
  for (const conflict of [{ MDN_PRODUCT_NAME: 'other' }, { MDN_PRODUCT_VERSION: '0.0.0' }]) {
    await assert.rejects(runApolloAdapter(parseV3InstallArgs(args, conflict), { getClient: assert.fail }), /product or version/);
  }
  await assert.rejects(runApolloAdapter({ ...opts, org: 'other' }), /configured target/);
});

const adapterArgs = op => ['--apollo-adapter', op, 'test-site', packed.archiveSha256, packed.archivePath];

// Only activation changes the installed receipt. A prepared candidate must fail live readback.
function driftedSite() {
  const document = JSON.parse(member('package/mondayv3.package.json')).document;
  const baseline = {
    id: 'baseline', state: 'installed', ontology: document.id, owner: 'org:monday',
    ontologyRelease: 'previous-release', packageDigest: packed.digests.packageDigest, solutionConfigDigest: '0'.repeat(64),
  };
  let active = baseline;
  let candidate;
  let evaluated = false;
  const calls = [];
  const client = {
    withOrganization() { return this; },
    withOntology() { return this; },
    async service(name, input) {
      calls.push(name);
      switch (name) {
        case 'list_organizations': return { items: [{ id: 'monday' }] };
        case 'list_solution_installations':
          return { items: active === baseline ? [baseline] : [active, { ...baseline, state: 'superseded' }] };
        case 'list_solution_install_jobs': return { items: [] };
        case 'raw_definition': return document;
        case 'validate_action': return { valid: true, release: active.ontologyRelease };
        case 'prepare_solution_upgrade': {
          const resolved = resolveSolutionForCustomer(input.package, input.overlay);
          candidate = {
            ...baseline, id: 'candidate', state: 'upgrade_prepared', ontologyRelease: 'next-release',
            packageDigest: input.package.packageDigest, solutionConfigDigest: resolved.solutionConfigDigest,
            details: { baseInstallationId: baseline.id },
          };
          return { installation: candidate, preparedRelease: candidate.ontologyRelease, bundleDigest: 'bundle' };
        }
        case 'record_bundle_evaluation':
          evaluated = input.passed && input.bundleDigest === 'bundle';
          return {};
        case 'evaluate_bundle_gate': return { passed: evaluated };
        case 'activate_solution_upgrade':
          assert.equal(input.installationId, candidate.id);
          active = { ...candidate, state: 'installed' };
          return { installation: active, ontologyRelease: active.ontologyRelease };
        default: assert.fail(`Unexpected service ${name}`);
      }
    },
  };
  return {
    calls,
    getClient: async () => client,
    adminStore: { securityEpoch: 1, resourceGrants: [] },
    getPrincipalClient: async () => ({
      async call() { throw Object.assign(new Error('PermissionDenied'), { status: 403 }); },
    }),
  };
}

test('Apollo apply refuses config drift before staging, while direct install still prepares only', async () => {
  const site = driftedSite();
  await assert.rejects(runApolloAdapter(parseV3InstallArgs(adapterArgs('apply'), {}), site), /--activate-upgrade/);
  assert.deepEqual(site.calls, ['list_organizations', 'list_solution_installations']);
  const staged = await installMondayV3(parseV3InstallArgs([], {}), site);
  assert.equal(staged.action, 'upgrade-prepared');
  assert.equal(staged.installation.state, 'upgrade_prepared');
  assert.ok(!site.calls.includes('activate_solution_upgrade'));
  const verify = parseV3InstallArgs([...adapterArgs('verify'), '--skip-automate', '--skip-operations'], {});
  await assert.rejects(runApolloAdapter(verify, site), /config_digest_match/);
});

test('explicit Apollo upgrade activates the candidate and immediate verify reads the same installed release', async () => {
  const site = driftedSite();
  const flags = ['--skip-automate', '--skip-operations'];
  const apply = parseV3InstallArgs([...adapterArgs('apply'), '--activate-upgrade', ...flags], {});
  const applied = await runApolloAdapter(apply, site);
  assert.equal(applied.manifest.action, 'upgrade-activated');
  assert.equal(applied.installation.release, 'next-release');
  assert.equal(applied.manifest.verification.ok, true);
  assert.equal(applied.manifest.verification.installation.state, 'installed');
  const verified = await runApolloAdapter(parseV3InstallArgs([...adapterArgs('verify'), ...flags], {}), site);
  assert.equal(verified.manifest.action, 'verify-only');
  assert.equal(verified.manifest.verification.ok, true);
  assert.equal(verified.manifest.verification.installation.solutionConfigDigest, packed.digests.solutionConfigDigest);
  assert.equal(verified.installation.release, applied.installation.release);
  assert.equal(site.calls.filter(name => name === 'activate_solution_upgrade').length, 1);
});

const cli = (...args) => spawnSync(process.execPath, [
  fileURLToPath(new URL('../scripts/install-monday-v3.mjs', import.meta.url)), ...args,
], { env: {}, encoding: 'utf8' });

test('Apollo apply cannot return a successful Spoke receipt from an offline dry run', () => {
  const result = cli(...adapterArgs('apply'), '--dry-run');
  assert.equal(result.status, 1);
  assert.equal(result.stdout, '');
  assert.match(result.stderr, /dry-run|active installation/);
});

const privateUrl = 'https://userMarker:passwordMarker@foundry.invalid:8443/site?queryMarker=valueMarker#fragmentMarker';
const sensitive = /userMarker|passwordMarker|queryMarker|valueMarker|fragmentMarker|inlineMarker/;

test('CLI diagnostics omit inline option values and URL credentials, queries and fragments', () => {
  assert.throws(() => parseV3InstallArgs(['--unknown=inlineMarker'], {}), /^Error: Unknown option: --unknown$/);
  for (const args of [['--unknown=inlineMarker'], ['--mode', privateUrl]]) {
    const result = cli(...args);
    assert.equal(result.status, 1);
    assert.equal(result.stdout, '');
    assert.match(result.stderr, /--unknown|--mode/);
    assert.doesNotMatch(result.stderr, sensitive);
  }
});

test('dry-run stdout, saved manifest and Apollo receipt contain only the public Foundry endpoint', async () => {
  const path = join(dir, 'dry-run.json');
  const result = cli('--dry-run', '--foundry-url', privateUrl, '--out', path);
  assert.equal(result.status, 0, result.stderr);
  const saved = readFileSync(path, 'utf8');
  assert.equal(saved, result.stdout);
  assert.doesNotMatch(saved + result.stderr, sensitive);
  const { manifestSha256, ...manifest } = JSON.parse(saved);
  assert.equal(manifest.target.foundryUrl, 'https://foundry.invalid:8443/site');
  assert.equal(manifestSha256, digest(manifest));
  const opts = parseV3InstallArgs([...adapterArgs('verify'), '--dry-run'], { FOUNDRY_URL: privateUrl });
  const receipt = await runApolloAdapter(opts, { getClient: assert.fail });
  assert.doesNotMatch(JSON.stringify(receipt), sensitive);
  assert.equal(receipt.manifest.target.foundryUrl, manifest.target.foundryUrl);
  const malformed = await installMondayV3(parseV3InstallArgs(['--dry-run', '--foundry-url', 'invalid?queryMarker'], {}));
  assert.equal(malformed.target.foundryUrl, '[invalid URL]');
});

test('adapter errors strip private URL parts from nested verification diagnostics', async () => {
  const site = driftedSite();
  const client = await site.getClient();
  const service = client.service;
  client.service = async (name, input) => {
    if (name === 'validate_action') throw new Error(`Probe failed at ${privateUrl}`);
    return service(name, input);
  };
  const opts = parseV3InstallArgs([...adapterArgs('verify'), '--skip-automate', '--skip-operations'], {});
  await assert.rejects(runApolloAdapter(opts, site), error => {
    assert.match(error.message, /Probe failed at https:\/\/foundry\.invalid:8443\/site/);
    assert.doesNotMatch(error.message, sensitive);
    return true;
  });
});

// Recompute the OUTER digest for malformed archives so each inner guard must stand on its own.
async function rejectArchive(bytes, pattern, op = 'apply', expected = sha(bytes)) {
  const path = join(dir, 'modified.tar.gz');
  writeFileSync(path, bytes);
  const opts = parseV3InstallArgs(['--apollo-adapter', op, 'test-site', expected, path], {});
  let contacted = false;
  await assert.rejects(runApolloAdapter(opts, {
    getClient() { contacted = true; throw new Error('unexpected Foundry call'); },
  }), pattern);
  assert.equal(contacted, false);
}

test('both adapter operations check the outer SHA and every member before contacting Foundry', async () => {
  await rejectArchive(archive, /archive SHA-256 mismatch/, 'verify', '0'.repeat(64));
  for (const [i, name] of names.entries()) {
    const altered = Buffer.from(tar);
    const data = member(name, altered);
    // Change only trailing whitespace where possible. Parsed JSON alone would miss this.
    data[data.length - 1] = 0x20;
    await rejectArchive(gzipSync(altered), err => err.message.includes(name), i % 2 ? 'apply' : 'verify');
  }
});

test('rewriting the member index cannot substitute a different native package or target', async () => {
  for (const name of ['release-descriptor.json', 'solution-package.json', 'solution-overlay.json', 'apollo-release-manifest.json']) {
    const altered = Buffer.from(tar);
    const data = member(name, altered);
    const offset = data.indexOf('monday');
    assert.ok(offset >= 0);
    data.write('sunday', offset);
    const release = member('release.json', altered);
    const oldHash = release.indexOf(sha(member(name)));
    assert.ok(oldHash >= 0);
    release.write(sha(data), oldHash);
    await rejectArchive(gzipSync(altered), /release.json|descriptor|member/);
  }
});

function changeHeader(name, edit) {
  const altered = Buffer.from(tar);
  const { pos } = records.get(name);
  const header = altered.subarray(pos, pos + 512);
  edit(header);
  header.fill(0x20, 148, 156);
  const sum = header.reduce((acc, x) => acc + x, 0);
  header.write(`${sum.toString(8).padStart(6, '0')}\0 `, 148);
  return gzipSync(altered);
}

test('adapter refuses traversal, links, duplicate names, unlisted members and truncated archives', async () => {
  const name = 'package/roles.json';
  for (const path of ['../outside', '/absolute', 'package/../roles.json', 'package/automate.json']) {
    await rejectArchive(changeHeader(name, h => h.fill(0, 0, 100).write(path)), /archive member/i);
  }
  for (const type of ['2', '1', 'x']) {
    await rejectArchive(changeHeader(name, h => {
      h.write(type, 156);
      h.write('../outside', 157);
    }), /archive member/i, 'verify');
  }
  const { pos, next } = [...records.values()].find(record => record.start + record.size < record.next);
  const badPadding = Buffer.from(tar);
  badPadding[next - 1] = 1;
  await rejectArchive(gzipSync(badPadding), /padding/i);
  await rejectArchive(gzipSync(tar.subarray(0, next - 1)), /length/i);
  await rejectArchive(gzipSync(Buffer.concat([tar.subarray(0, -1024), tar.subarray(pos, next), tar.subarray(-1024)])), /archive end/i);
  await rejectArchive(gzipSync(tar.subarray(0, pos)), /archive member/i);
  const link = join(dir, 'linked.tar.gz');
  symlinkSync(packed.archivePath, link);
  const opts = parseV3InstallArgs(['--apollo-adapter', 'verify', 'test-site', packed.archiveSha256, link], {});
  await assert.rejects(runApolloAdapter(opts, { getClient: assert.fail }), /symlink|ELOOP/i);
});

test('packer and adapter enforce the same expanded size bound', async () => {
  // Keep the oversized implementation sparse. The manifest must still pin its real digest.
  const packageDir = join(dir, 'oversized');
  mkdirSync(packageDir);
  for (const name of REQUIRED_V3_PACKAGE_FILES) writeFileSync(join(packageDir, name), member(`package/${name}`));
  const path = join(packageDir, 'implementation.mjs');
  truncateSync(path, 64 * 1024 * 1024 + 1);
  const bytes = readFileSync(path);
  const manifest = JSON.parse(member('package/manifest.json'));
  manifest.implementation.sha256 = sha(bytes);
  writeFileSync(join(packageDir, 'manifest.json'), JSON.stringify(manifest));
  assert.throws(() => packApolloV3Release({ ...options, outDir: dir, packageDir }), /expanded archive size/);
  await rejectArchive(gzipSync(bytes), { code: 'ERR_BUFFER_TOO_LARGE' });
});
