#!/usr/bin/env node
// Read-only drift check comparing pinned MondayV3 release version & definitionDigest in host sync
// scripts (e.g. /opt/monday-foundry/sync/*.mjs) against solution-v3/package/manifest.json.
// Exits 0 only when at least one script has pins and all pins match the active manifest.
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';

function parseArgs(argv) {
  const opts = {
    manifest: resolve(process.cwd(), 'solution-v3/package/manifest.json'),
    syncDir: '/opt/monday-foundry/sync',
    json: false,
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--manifest' && argv[i + 1]) {
      opts.manifest = resolve(argv[++i]);
    } else if (arg === '--sync-dir' && argv[i + 1]) {
      opts.syncDir = resolve(argv[++i]);
    } else if (arg === '--json') {
      opts.json = true;
    } else if (arg === '--help' || arg === '-h') {
      console.log('Usage: node scripts/check-host-sync-pins.mjs [--manifest <path>] [--sync-dir <dir>] [--json]');
      process.exit(0);
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }
  return opts;
}

// Skip comments and regex literals before matching quotes in CSV escaping code.
const COMMENTS_OR_LITERALS = new RegExp([
  /\/\/[^\r\n]*|\/\*[\s\S]*?\*\//,
  /(?<=[(=,:!&|?;]\s*)\/(?:\\.|[^/\\\r\n])+\/[dgimsuvy]*/,
  /'(?:\\[\s\S]|[^'\\\r\n])*'|"(?:\\[\s\S]|[^"\\\r\n])*"/,
  /`(?:\\[\s\S]|[^`\\])*`/,
].map((pattern) => pattern.source).join('|'), 'g');

function extractPins(text) {
  const code = text.replace(COMMENTS_OR_LITERALS, (token) => {
    if (token.startsWith('/')) return ' ';
    return /^['"](?:MondayV3|\d+\.\d+\.\d+|[a-f0-9]{64})['"]$/.test(token) ? token : '""';
  });
  const values = (source, pattern) => [...source.matchAll(pattern)].map((match) => match[1]);
  const versionPin = /\b(?:releaseVersion|expectedVersion|PINNED_VERSION|ONTOLOGY_VERSION)\s*[:=]\s*['"](\d+\.\d+\.\d+)['"]/g;
  const versions = values(code, versionPin);
  const digests = values(code, /\b(?:(?:expectedDigest|PINNED_DIGEST|DEFINITION_DIGEST)\s*[:=]|definitionDigest\s*=)\s*['"]([a-f0-9]{64})['"]/g);

  // Generic version and digest fields also occur in unrelated resource descriptors.
  for (const [, pinned, fields] of code.matchAll(/(\bPINNED\s*=\s*)?\{([^{}]*)\}/g)) {
    if (pinned) {
      versions.push(...values(fields, /\bversion\s*:\s*['"](\d+\.\d+\.\d+)['"]/g));
      digests.push(...values(fields, /\bdigest\s*:\s*['"]([a-f0-9]{64})['"]/g));
    }
    if (pinned || values(fields, versionPin).length) {
      digests.push(...values(fields, /\bdefinitionDigest\s*:\s*['"]([a-f0-9]{64})['"]/g));
    }
  }
  versions.push(...values(code, /\baccess\.ontology\s*!==\s*['"]MondayV3['"]\s*\|\|\s*access\.version\s*!==\s*['"](\d+\.\d+\.\d+)['"]/g));
  digests.push(...values(code, /\b(?:body|health)\.definitionDigest\s*!==\s*['"]([a-f0-9]{64})['"]/g));
  if (/\b(?:body|health)\.definitionDigest\s*!==\s*definition\b/.test(code)) {
    digests.push(...values(code, /\bconst\s+definition\s*=\s*['"]([a-f0-9]{64})['"]/g));
  }
  return { versions, digests };
}

export function inspectSyncPins({ manifestPath, syncDir }) {
  const manifest = JSON.parse(readFileSync(manifestPath, 'utf8'));
  const expectedDigest = String(manifest.definitionDigest ?? '');
  let expectedVersion = String(manifest.version ?? '');
  if (!expectedVersion && manifest.definition) {
    const defPath = resolve(dirname(manifestPath), String(manifest.definition));
    const defPkg = JSON.parse(readFileSync(defPath, 'utf8'));
    expectedVersion = String(defPkg.version ?? defPkg.ontology?.version ?? '');
  }
  if (!expectedVersion || !/^[a-f0-9]{64}$/.test(expectedDigest)) {
    throw new Error(`Invalid manifest version/definitionDigest in ${manifestPath}`);
  }

  const entries = readdirSync(syncDir)
    .filter((name) => name.endsWith('.mjs') && !name.includes('.bak'))
    .sort();

  const checkedFiles = [];
  const drifts = [];

  for (const name of entries) {
    const fullPath = join(syncDir, name);
    if (!statSync(fullPath).isFile()) continue;
    const { versions, digests } = extractPins(readFileSync(fullPath, 'utf8'));
    if (!versions.length && !digests.length) continue;

    checkedFiles.push({ file: name, versions: [...new Set(versions)], digests: [...new Set(digests)] });
    for (const found of new Set(versions)) {
      if (found !== expectedVersion) {
        drifts.push({ file: name, kind: 'version', found, expected: expectedVersion });
      }
    }
    for (const found of new Set(digests)) {
      if (found !== expectedDigest) {
        drifts.push({ file: name, kind: 'definitionDigest', found, expected: expectedDigest });
      }
    }
  }

  return {
    ok: drifts.length === 0,
    manifestPath,
    syncDir,
    expectedVersion,
    expectedDigest,
    checkedCount: checkedFiles.length,
    checkedFiles,
    drifts,
  };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const opts = parseArgs(process.argv.slice(2));
  const report = inspectSyncPins({ manifestPath: opts.manifest, syncDir: opts.syncDir });
  if (!report.checkedCount) {
    report.ok = false;
    console.error(`FAIL: No MondayV3 pins recognized in ${report.syncDir}`);
  }
  if (opts.json) {
    console.log(JSON.stringify(report, null, 2));
  } else if (report.ok) {
    console.log(`PASS: ${report.checkedCount} pinned sync script(s) in ${report.syncDir} match MondayV3 ${report.expectedVersion} (${report.expectedDigest.slice(0, 12)}...)`);
  } else if (report.drifts.length) {
    console.error(`FAIL: ${report.drifts.length} pin drift(s) in ${report.syncDir} against MondayV3 ${report.expectedVersion} (${report.expectedDigest.slice(0, 12)}...):`);
    for (const d of report.drifts) {
      console.error(`  - ${d.file}: ${d.kind} found=${d.found} expected=${d.expected}`);
    }
  }
  process.exit(report.ok ? 0 : 1);
}
