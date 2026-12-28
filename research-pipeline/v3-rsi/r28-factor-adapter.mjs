// MondayV3 P2 R28 Factor Assets & Cross-Model Lineage Adapter.
// Reads the empirically audited `r28-factor-inventory.json` and real R28 worker bytes
// to build governed `RegisterFactor`, `RegisterFactorVersion`, and `RecordModelFactorConsumption`
// payloads strictly separating logical definitions, executable ASTs, transforms, and reference digests.
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, readFileSync, realpathSync, statSync } from 'node:fs';
import { basename, dirname, isAbsolute, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  canonicalJsonBoundary,
  sha256HexBoundary,
  buildProtectedWindowBoundaryPayload,
} from '../../solution-v3/handlers/protected-window-boundary.mjs';
import {
  computeCanonicalFactorDefinitionDigest,
  computeFactorVersionImmutabilityDigest,
  r28ProductionContract,
  detectInlineMatrixOrWeightBlob,
  FACTOR_COMMIT_SHA_RE,
  FACTOR_SHA256_RE,
} from '../../solution-v3/handlers/factor-assets-validator.mjs';

export const R28_INVENTORY_URL = new URL('./r28-factor-inventory.json', import.meta.url);
export const R28_WORKER_URL = new URL('../pipeline_worker_r28_xs_dl_foundry.py', import.meta.url);
export const R28_REPO_ROOT = resolve(dirname(fileURLToPath(R28_INVENTORY_URL)), '../..');
export const R28_DATASET_FAMILY = 'monday.bybit_1h_oi_funding_183d.v1';
export const R28_FACTOR_FAMILY = 'r28_xs_perp';
const FABRICATED_FRAGMENT_RE = /#(?:tab_52|cs_z_26|ts_z_26)\b/i;

export const ARM_CONSUMED_MATRIX_KEYS = Object.freeze({
  arm0_zerofit_xs_ridge: ['tab_52'],
  arm0b_purged_cv_xs_ridge: ['tab_52'],
  arm1_lgbm_xs_3seed: ['tab_52'],
  arm2_temporal_tcn_3seed: ['cs_z_26'],
  arm3_xs_asset_transformer_3seed: ['cs_z_26', 'tab_52'],
  arm4_hetero_xs_dl_lgbm_ensemble: ['cs_z_26', 'tab_52'],
});

export function loadR28FactorInventory() {
  return JSON.parse(readFileSync(R28_INVENTORY_URL, 'utf8'));
}

export function computeLiveR28WorkerSha256() {
  const bytes = readFileSync(R28_WORKER_URL);
  return createHash('sha256').update(bytes).digest('hex');
}

export function resolveLiveRepoCommitSha({ cwd = R28_REPO_ROOT } = {}) {
  try {
    const out = execFileSync('git', ['rev-parse', 'HEAD'], { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim().toLowerCase();
    return FACTOR_COMMIT_SHA_RE.test(out) ? out : null;
  } catch {
    return null;
  }
}

function resolveLocalUriToPath(uri, baseDir = R28_REPO_ROOT) {
  if (typeof uri !== 'string' || !uri.trim()) return null;
  const trimmed = uri.trim();
  if (FABRICATED_FRAGMENT_RE.test(trimmed)) return null;
  if (trimmed.startsWith('file://')) {
    if (trimmed.includes('#')) return null;
    try {
      return fileURLToPath(trimmed);
    } catch {
      return null;
    }
  }
  if (/^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//.test(trimmed) || trimmed.includes('#')) return null;
  return isAbsolute(trimmed) ? trimmed : resolve(baseDir, trimmed);
}

function isExistingFileJs(filePath) {
  if (!filePath || !existsSync(filePath)) return false;
  try {
    return statSync(filePath).isFile();
  } catch {
    return false;
  }
}

function sha256FileHexJs(filePath) {
  return createHash('sha256').update(readFileSync(filePath)).digest('hex');
}

const cmpCodepoint = (a, b) => (a < b ? -1 : a > b ? 1 : 0);
const COMMIT_SHA40_RE_JS = /^[a-f0-9]{40}$/;
const VALID_EXPORTED_SCOPES_JS = new Set(['exported_arm', 'exported_winner_only']);

function runGitJs(args, cwd, { binary = false } = {}) {
  try {
    const out = execFileSync('git', args, {
      cwd,
      encoding: binary ? 'buffer' : 'utf8',
      stdio: ['ignore', 'pipe', 'ignore'],
      timeout: 5000,
    });
    return { ok: true, out };
  } catch {
    return { ok: false, out: binary ? Buffer.alloc(0) : '' };
  }
}

function verifyCodeProvenanceAgainstGitAndDiskJs(codeFile, {
  diskSha256,
  targetCommitSha = null,
  declaredCommitSha = null,
  expectedTrackedRelPath = null,
}) {
  const reasons = [];
  const realFile = realpathSync(codeFile);
  const topRes = runGitJs(['rev-parse', '--show-toplevel'], dirname(realFile));
  if (!topRes.ok || !topRes.out.trim()) {
    return { ok: false, reasons: ['git_unavailable_or_not_a_repo'], verifiedCommitBlobSha256: null, trackedRepoRelativePath: null };
  }
  const realTop = realpathSync(topRes.out.trim());
  const relPosix = relative(realTop, realFile).split('\\').join('/');
  if (!relPosix || relPosix.startsWith('..') || isAbsolute(relPosix)) {
    reasons.push('path_outside_git_repo');
  }
  if (expectedTrackedRelPath) {
    const expNorm = String(expectedTrackedRelPath).replace(/\\/g, '/').replace(/^\.\//, '');
    if (relPosix !== expNorm) {
      reasons.push(`tracked_path_mismatch:expected=${expNorm}:actual=${relPosix}`);
    }
  }

  const headRes = runGitJs(['rev-parse', 'HEAD'], realTop);
  const gitHeadSha = headRes.ok && COMMIT_SHA40_RE_JS.test(headRes.out.trim().toLowerCase())
    ? headRes.out.trim().toLowerCase()
    : null;
  if (!gitHeadSha) reasons.push('git_head_unavailable');

  for (const [label, cand] of [['declared', declaredCommitSha], ['claimed', targetCommitSha]]) {
    if (cand === null || cand === undefined) continue;
    const cNorm = String(cand).trim().toLowerCase();
    if (!COMMIT_SHA40_RE_JS.test(cNorm)) {
      reasons.push(`${label}_commit_invalid_format`);
      continue;
    }
    const verRes = runGitJs(['rev-parse', '--verify', `${cNorm}^{commit}`], realTop);
    if (!verRes.ok || verRes.out.trim().toLowerCase() !== cNorm) {
      reasons.push(`${label}_commit_not_found`);
      continue;
    }
    if (gitHeadSha && cNorm !== gitHeadSha) {
      reasons.push(`${label}_commit_mismatch_head`);
    }
  }

  if (relPosix && !relPosix.startsWith('..')) {
    const sfRes = runGitJs(['status', '--porcelain', '--', relPosix], realTop);
    if (!sfRes.ok) reasons.push('git_source_status_unverifiable');
    else if (sfRes.out.trim()) reasons.push('dirty_source_file');
  }

  const stRes = runGitJs(['status', '--porcelain'], realTop);
  if (!stRes.ok) reasons.push('git_status_unverifiable');
  else if (stRes.out.trim()) reasons.push('dirty_git_worktree');

  let commitBlobSha256 = null;
  const blobCommit = (targetCommitSha && COMMIT_SHA40_RE_JS.test(String(targetCommitSha).trim().toLowerCase()))
    ? String(targetCommitSha).trim().toLowerCase()
    : gitHeadSha;
  if (blobCommit && relPosix && !relPosix.startsWith('..')) {
    const catRes = runGitJs(['cat-file', '-p', `${blobCommit}:${relPosix}`], realTop, { binary: true });
    if (!catRes.ok) {
      reasons.push('file_not_tracked_at_commit');
    } else {
      commitBlobSha256 = createHash('sha256').update(catRes.out).digest('hex');
      if (commitBlobSha256 !== diskSha256.toLowerCase()) {
        reasons.push('commit_blob_digest_mismatch');
      }
    }
  }

  const uniqReasons = [...new Set(reasons)].sort();
  return {
    ok: uniqReasons.length === 0 && Boolean(gitHeadSha) && commitBlobSha256 === diskSha256.toLowerCase(),
    reasons: uniqReasons,
    verifiedCommitBlobSha256: commitBlobSha256,
    trackedRepoRelativePath: relPosix,
  };
}

/**
 * JS mirror of `verify_r28_execution_manifest` — independently verifies disk + git code provenance,
 * materialized matrices, and strict separation between `executedArms` and `exportedArtifactArms`.
 */
export function verifyR28ExecutionManifest(manifest, {
  baseDir = R28_REPO_ROOT,
  requireVerifiedCodeCommit = false,
  expectedTrackedRelPath = null,
} = {}) {
  const errors = [];
  const checkedMatrices = [];
  const checkedExecutedArms = [];
  const checkedExportedArms = [];

  const blobErr = detectInlineMatrixOrWeightBlob(manifest, 0, 24);
  if (blobErr) {
    return {
      ok: false,
      verificationStatus: 'failed',
      errors: [`reference_digest_only_violation:${blobErr}`],
      checkedMatrices,
      checkedExecutedArms,
      checkedExportedArtifactArms: checkedExportedArms,
      checkedArms: checkedExportedArms,
    };
  }
  if (manifest?.schema !== 'monday.r28_factor_lineage_manifest.v2') {
    errors.push(`unsupported_schema:${manifest?.schema}`);
  }
  const recManifestDigest = manifest?.manifestDigest;
  if (typeof recManifestDigest === 'string' && FACTOR_SHA256_RE.test(recManifestDigest)) {
    const { manifestDigest: _omit, ...rest } = manifest;
    const expected = sha256HexBoundary(canonicalJsonBoundary(rest));
    if (expected !== recManifestDigest) {
      errors.push(`manifest_digest_mismatch:expected=${expected}:got=${recManifestDigest}`);
    }
  } else {
    errors.push('missing_or_invalid_manifest_digest');
  }

  // Independently verify code provenance against disk AND live git (NEVER blindly trust claimed status!)
  const cp = manifest?.codeProvenance ?? {};
  const codePathCand = cp.resolvedCodePath || cp.codePath || '';
  let codeFile = resolveLocalUriToPath(codePathCand, baseDir);
  if (!isExistingFileJs(codeFile) && cp.codePath) {
    const alt = resolve(R28_REPO_ROOT, cp.codePath);
    if (isExistingFileJs(alt)) codeFile = alt;
  }
  let liveCodeSha = null;
  if (!isExistingFileJs(codeFile)) {
    errors.push(`code_path_unresolvable:${codePathCand}`);
  } else if (!FACTOR_SHA256_RE.test(String(cp.codeDigest ?? ''))) {
    errors.push('code_digest_missing_or_invalid');
  } else {
    liveCodeSha = sha256FileHexJs(codeFile);
    if (liveCodeSha !== String(cp.codeDigest).toLowerCase()) {
      errors.push(`code_digest_mismatch:expected=${cp.codeDigest}:actual=${liveCodeSha}`);
    }
  }

  const claimedStatus = cp.codeProvenanceStatus;
  const claimedCommit = cp.codeCommitSha ?? null;
  if (claimedStatus !== 'verified' && claimedStatus !== 'unverified') {
    errors.push('invalid_code_provenance_status');
  }
  if (claimedStatus === 'unverified' && claimedCommit !== null) {
    errors.push('unverified_status_with_non_null_code_commit_sha');
  }
  const claimedVerified = claimedStatus === 'verified' || claimedCommit !== null;
  let gitCommitCryptographicallyVerified = false;

  if (claimedVerified || requireVerifiedCodeCommit) {
    if (typeof claimedCommit !== 'string' || !COMMIT_SHA40_RE_JS.test(claimedCommit.trim().toLowerCase())) {
      errors.push('code_provenance_claim_invalid:missing_or_invalid_code_commit_sha');
    } else if (isExistingFileJs(codeFile) && liveCodeSha) {
      let expRel = expectedTrackedRelPath ?? cp.trackedRepoRelativePath ?? null;
      if (!expRel && typeof cp.codePath === 'string' && cp.codePath && !isAbsolute(cp.codePath) && !cp.codePath.startsWith('file://')) {
        expRel = cp.codePath;
      }
      const gcheck = verifyCodeProvenanceAgainstGitAndDiskJs(codeFile, {
        diskSha256: liveCodeSha,
        targetCommitSha: claimedCommit.trim().toLowerCase(),
        declaredCommitSha: cp.declaredCodeCommitSha ?? null,
        expectedTrackedRelPath: expRel,
      });
      if (cp.verifiedCommitBlobSha256 && gcheck.verifiedCommitBlobSha256 !== String(cp.verifiedCommitBlobSha256).trim().toLowerCase()) {
        gcheck.reasons.push('recorded_verified_blob_sha_mismatch');
        gcheck.ok = false;
      }
      if (gcheck.ok) {
        gitCommitCryptographicallyVerified = true;
      } else {
        const prefix = claimedVerified ? 'code_provenance_claim_invalid' : 'code_commit_unverified';
        for (const r of [...new Set(gcheck.reasons)].sort()) {
          errors.push(`${prefix}:${r}`);
        }
      }
    }
  }

  // Verify materialized matrices
  const ev = manifest?.executionEvidence ?? {};
  const mats = ev.materializedMatrices ?? {};
  const matEntries = Object.entries(mats);
  if (matEntries.length === 0) errors.push('no_materialized_matrices');
  const verifiedMats = new Map();
  for (const [mkey, mval] of matEntries) {
    const uri = String(mval?.uri ?? '').trim();
    const sha = String(mval?.sha256 ?? '').trim().toLowerCase();
    if (FABRICATED_FRAGMENT_RE.test(uri)) {
      errors.push(`matrix_fabricated_fragment_uri:${mkey}:${uri}`);
      continue;
    }
    const mpath = resolveLocalUriToPath(uri, baseDir);
    if (!isExistingFileJs(mpath)) {
      errors.push(`matrix_uri_unresolvable:${mkey}:${uri}`);
      continue;
    }
    if (!FACTOR_SHA256_RE.test(sha)) {
      errors.push(`matrix_invalid_sha256:${mkey}:${sha}`);
      continue;
    }
    const liveSha = sha256FileHexJs(mpath);
    const liveSize = statSync(mpath).size;
    if (liveSize <= 0) {
      errors.push(`matrix_empty_file:${mkey}`);
      continue;
    }
    if (liveSha !== sha) {
      errors.push(`matrix_digest_mismatch:${mkey}:expected=${sha}:actual=${liveSha}`);
      continue;
    }
    if (mval.byteSize !== undefined && Number(mval.byteSize) !== liveSize) {
      errors.push(`matrix_bytesize_mismatch:${mkey}:expected=${mval.byteSize}:actual=${liveSize}`);
      continue;
    }
    verifiedMats.set(mkey, mval);
    checkedMatrices.push(mkey);
  }

  // Verify executedArms vs exportedArtifactArms separation & complete artifact lists
  const execArms = Array.isArray(ev.executedArms) ? ev.executedArms : [];
  if (execArms.length === 0) errors.push('no_executed_arms_in_execution_evidence');
  const exportedArms = Array.isArray(ev.exportedArtifactArms)
    ? ev.exportedArtifactArms
    : (ev.exportedArtifactArms === undefined ? execArms.filter((a) => a?.artifactsExported !== false) : []);
  if (ev.exportedArtifactArms !== undefined && !Array.isArray(ev.exportedArtifactArms)) {
    errors.push('invalid_exportedArtifactArms_type');
  }

  const checkArmMatrixBindings = (arm, armName) => {
    const expectedKeys = ARM_CONSUMED_MATRIX_KEYS[armName];
    const actualKeys = Array.isArray(arm.consumedMatrixKeys) ? arm.consumedMatrixKeys : [];
    if (expectedKeys && JSON.stringify(actualKeys) !== JSON.stringify(expectedKeys)) {
      errors.push(`arm_matrix_key_mismatch:${armName}`);
    }
    if (armName === 'arm2_temporal_tcn_3seed') {
      if (JSON.stringify(actualKeys) !== JSON.stringify(['cs_z_26'])) {
        errors.push(`tcn_arm_must_bind_cs_z_26_only:${JSON.stringify(actualKeys)}`);
      }
      const cfeats = Array.isArray(arm.consumedFeatureNames) ? arm.consumedFeatureNames : [];
      if (cfeats.length !== 26 || !cfeats.every((f) => String(f).startsWith('cs_'))) {
        errors.push(`tcn_arm_must_consume_26_cs_features:count=${cfeats.length}`);
      }
      if ((arm.consumedMatrixRefs ?? []).some((r) => r?.matrixKey === 'tab_52')) {
        errors.push('tcn_arm_forbidden_tab_52_binding');
      }
    }
    const refByKey = new Map((arm.consumedMatrixRefs ?? []).map((r) => [r.matrixKey, r]));
    for (const mk of actualKeys) {
      if (!verifiedMats.has(mk)) errors.push(`arm_missing_verified_matrix:${armName}:${mk}`);
      else if (!refByKey.has(mk)) errors.push(`arm_missing_consumed_matrix_ref:${armName}:${mk}`);
      else if (refByKey.get(mk).sha256 !== verifiedMats.get(mk).sha256 || refByKey.get(mk).uri !== verifiedMats.get(mk).uri) {
        errors.push(`arm_matrix_ref_mismatch:${armName}:${mk}`);
      }
    }
  };

  const verifyExportedArtifacts = (arm, armName) => {
    const arts = Array.isArray(arm.artifacts) ? arm.artifacts : [];
    if (arts.length === 0) {
      errors.push(`arm_missing_artifacts:${armName}`);
      return false;
    }
    let armOk = true;
    for (const art of arts) {
      const auri = String(art?.uri ?? '').trim();
      const asha = String(art?.sha256 ?? '').trim().toLowerCase();
      const apath = resolveLocalUriToPath(auri, baseDir);
      if (!isExistingFileJs(apath)) {
        errors.push(`artifact_uri_unresolvable:${armName}:${auri}`);
        armOk = false;
        continue;
      }
      if (!FACTOR_SHA256_RE.test(asha)) {
        errors.push(`artifact_invalid_sha256:${armName}:${auri}`);
        armOk = false;
        continue;
      }
      const liveSha = sha256FileHexJs(apath);
      const liveSize = statSync(apath).size;
      if (liveSha !== asha) {
        errors.push(`artifact_digest_mismatch:${armName}:${basename(apath)}`);
        armOk = false;
        continue;
      }
      if (art.byteSize !== undefined && Number(art.byteSize) !== liveSize) {
        errors.push(`artifact_bytesize_mismatch:${armName}:${basename(apath)}`);
        armOk = false;
        continue;
      }
    }
    if (armOk) {
      const canonicalItems = arts
        .map((a) => ({
          uri: String(a.uri),
          filename: String(a.filename || basename(String(a.uri))),
          role: String(a.role || 'artifact'),
          sha256: String(a.sha256).toLowerCase(),
          byteSize: Number(a.byteSize),
        }))
        .sort((x, y) => (
          cmpCodepoint(x.filename, y.filename)
          || cmpCodepoint(x.uri, y.uri)
          || cmpCodepoint(x.role, y.role)
        ));
      const expectedBundle = sha256HexBoundary(canonicalJsonBoundary(canonicalItems));
      if (arm.artifactBundleDigest !== expectedBundle) {
        errors.push(`artifact_bundle_digest_mismatch:${armName}`);
        return false;
      }
    }
    return armOk;
  };

  const executedByName = new Map();
  const exportedNamesSet = new Set();

  for (const arm of execArms) {
    const armName = String(arm?.armName ?? '<unknown>');
    if (executedByName.has(armName)) {
      errors.push(`duplicate_arm_name:executedArms:${armName}`);
      continue;
    }
    if (arm?.executed !== true) {
      errors.push(`unexecuted_arm_in_executed_list:${armName}`);
      continue;
    }
    executedByName.set(armName, arm);
    checkArmMatrixBindings(arm, armName);
    if (arm?.artifactsExported === true) {
      if (!VALID_EXPORTED_SCOPES_JS.has(arm?.exportScope)) {
        errors.push(`exported_arm_invalid_scope:${armName}:${arm?.exportScope}`);
      }
      if (arm?.eligibleForModelArtifactConsumption !== true) {
        errors.push(`exported_arm_marked_ineligible:${armName}`);
      }
      if (verifyExportedArtifacts(arm, armName)) {
        checkedExecutedArms.push(armName);
      }
    } else {
      if (arm?.exportScope !== 'executed_in_memory_only') {
        errors.push(`in_memory_arm_invalid_scope:${armName}:${arm?.exportScope}`);
      }
      if ((Array.isArray(arm?.artifacts) && arm.artifacts.length > 0) || Boolean(arm?.artifactBundleDigest)) {
        errors.push(`in_memory_arm_has_artifacts:${armName}`);
      }
      if (arm?.eligibleForModelArtifactConsumption === true) {
        errors.push(`in_memory_arm_marked_eligible_for_model_artifact:${armName}`);
      }
      checkedExecutedArms.push(armName);
    }
  }

  for (const arm of exportedArms) {
    const armName = String(arm?.armName ?? '<unknown>');
    if (exportedNamesSet.has(armName)) {
      errors.push(`duplicate_arm_name:exportedArtifactArms:${armName}`);
      continue;
    }
    if (arm?.executed !== true) {
      errors.push(`unexecuted_arm_in_exported_list:${armName}`);
      continue;
    }
    if (arm?.artifactsExported !== true) {
      errors.push(`in_memory_arm_in_exported_list:${armName}`);
      continue;
    }
    checkArmMatrixBindings(arm, armName);
    if (!VALID_EXPORTED_SCOPES_JS.has(arm?.exportScope)) {
      errors.push(`exported_arm_invalid_scope:${armName}:${arm?.exportScope}`);
    }
    if (arm?.eligibleForModelArtifactConsumption !== true) {
      errors.push(`exported_arm_marked_ineligible:${armName}`);
    }
    const execArm = executedByName.get(armName);
    if (!execArm) {
      errors.push(`exported_arm_missing_from_executedArms:${armName}`);
    } else {
      const sameKeys = JSON.stringify(Array.isArray(execArm.consumedMatrixKeys) ? execArm.consumedMatrixKeys : [])
        === JSON.stringify(Array.isArray(arm.consumedMatrixKeys) ? arm.consumedMatrixKeys : []);
      const sameFeats = JSON.stringify(Array.isArray(execArm.consumedFeatureNames) ? execArm.consumedFeatureNames : [])
        === JSON.stringify(Array.isArray(arm.consumedFeatureNames) ? arm.consumedFeatureNames : []);
      if (
        execArm.artifactsExported !== true
        || execArm.exportScope !== arm.exportScope
        || execArm.artifactBundleDigest !== arm.artifactBundleDigest
        || !sameKeys
        || !sameFeats
      ) {
        errors.push(`exported_arm_contradicts_executed_arm:${armName}`);
      }
    }
    exportedNamesSet.add(armName);
    if (verifyExportedArtifacts(arm, armName)) {
      checkedExportedArms.push(armName);
    }
  }

  // Every executed arm marked `artifactsExported: true` MUST appear in `exportedArtifactArms` (independent of `ev.arms`)
  for (const [aname, execArm] of executedByName.entries()) {
    if (execArm?.artifactsExported === true && !exportedNamesSet.has(aname)) {
      errors.push(`inconsistent_exported_arm_missing_from_exportedArtifactArms:${aname}`);
    }
  }

  // Mirror Python verifier: cross-check `arms` table against `executedArms` and `exportedArtifactArms`
  const allArms = Array.isArray(ev.arms) ? ev.arms : [];
  const seenAllArms = new Set();
  for (const a of allArms) {
    const aname = a?.armName;
    if (seenAllArms.has(aname)) {
      errors.push(`duplicate_arm_name:arms:${aname}`);
      continue;
    }
    seenAllArms.add(aname);
    if (a?.executed === true && !executedByName.has(aname)) {
      errors.push(`inconsistent_executed_arm_missing_from_executedArms:${aname}`);
    }
    if (a?.artifactsExported === true && !exportedNamesSet.has(aname)) {
      errors.push(`inconsistent_exported_arm_missing_from_exportedArtifactArms:${aname}`);
    }
    if (a?.executed === false) {
      if (a?.artifactsExported === true || (Array.isArray(a?.artifacts) && a.artifacts.length > 0) || Boolean(a?.artifactBundleDigest)) {
        errors.push(`unexecuted_arm_has_artifacts:${aname}`);
      }
      if (a?.eligibleForModelArtifactConsumption === true) {
        errors.push(`unexecuted_arm_marked_eligible_for_model_artifact:${aname}`);
      }
    }
    if (a?.executed === true && a?.artifactsExported === false) {
      if ((Array.isArray(a?.artifacts) && a.artifacts.length > 0) || Boolean(a?.artifactBundleDigest)) {
        errors.push(`in_memory_arm_has_artifacts:${aname}`);
      }
      if (a?.eligibleForModelArtifactConsumption === true) {
        errors.push(`in_memory_arm_marked_eligible_for_model_artifact:${aname}`);
      }
    }
  }

  const uniqErrors = [...new Set(errors)].sort();
  const ok = uniqErrors.length === 0;
  const checkedExportedSorted = [...new Set(checkedExportedArms)].sort();
  return {
    ok,
    verificationStatus: !ok ? 'failed' : (gitCommitCryptographicallyVerified ? 'verified' : 'verified_files_unverified_commit'),
    errors: uniqErrors,
    checkedMatrices: [...new Set(checkedMatrices)].sort(),
    checkedExecutedArms: [...new Set(checkedExecutedArms)].sort(),
    checkedExportedArtifactArms: checkedExportedSorted,
    checkedArms: checkedExportedSorted,
  };
}

/**
 * Authoritative non-sensitive protected-window boundary projection for R28's 183d dataset
 * (`SEALED_HOLDOUT_FROM = 2026-12-08T00:00:00Z`; ZERO sealed holdout data read!).
 */
export function buildR28BoundaryProjection({
  boundaryId = 'gov:boundary:monday.bybit_1h_oi_funding_183d.v1',
  boundaryAuthorityProducer = 'proerror77/monday',
  extraProtectedWindows = [],
  restrictedRefIds = [],
  boundaryGeneratedAt = new Date(Date.now() - 60_000).toISOString(),
  boundaryExpiresAt = new Date(Date.now() + 30 * 86_400_000).toISOString(),
} = {}) {
  return buildProtectedWindowBoundaryPayload({
    boundaryId,
    title: 'Authoritative Protected-Window Boundary Projection (monday.bybit_1h_oi_funding_183d.v1)',
    datasetFamily: R28_DATASET_FAMILY,
    boundaryAuthorityProducer,
    boundaryGeneratedAt,
    boundaryExpiresAt,
    protectedWindows: [
      {
        windowId: 'src:split:r28-sealed-holdout-from-2026-12-08',
        role: 'sealed_holdout',
        rangeFrom: '2026-12-08T00:00:00.000Z',
        rangeTo: '2026-12-31T23:59:59.000Z',
        purgeGapSeconds: 86_400,
      },
      ...extraProtectedWindows,
    ],
    restrictedRefIds,
  });
}

function clipFactorAst(expr, loStr, hiStr) {
  const hiConst = { Terminal: { Constant: String(hiStr) } };
  const loConst = { Terminal: { Constant: String(loStr) } };
  const upperClipped = {
    Call: {
      operator: 'IfElse',
      args: [
        { Call: { operator: 'GreaterThan', args: [expr, hiConst] } },
        hiConst,
        expr,
      ],
    },
  };
  return {
    Call: {
      operator: 'IfElse',
      args: [
        { Call: { operator: 'LessThan', args: [upperClipped, loConst] } },
        loConst,
        upperClipped,
      ],
    },
  };
}

const R28_RET_CLIP_BPS = {
  1: 1000,
  4: 1500,
  12: 2000,
  24: 2500,
  72: 3500,
  168: 5000,
};

const R28_OI_CLIP_BPS = {
  4: 1500,
  24: 2500,
  72: 3500,
};

/**
 * Builds canonical Rust `FactorAst` (`Terminal`/`Call`) for ALL 15 Rust-DSL-compatible R28 raw factors,
 * including exact clipping via `IfElse`/`GreaterThan`/`LessThan`.
 */
export function buildRustFactorAstForR28Slug(canonicalSlug) {
  const logRetMatch = /^r28_ret_(\d+)h$/.exec(canonicalSlug);
  if (logRetMatch) {
    const lag = Number(logRetMatch[1]);
    const clip = R28_RET_CLIP_BPS[lag];
    const rawExpr = {
      Call: {
        operator: 'Mul',
        args: [
          { Terminal: { Constant: '10000' } },
          {
            Call: {
              operator: 'Delta',
              args: [
                { Call: { operator: 'Log', args: [{ Terminal: { Field: 'close' } }] } },
                { Terminal: { Constant: String(lag) } },
              ],
            },
          },
        ],
      },
    };
    return clip ? clipFactorAst(rawExpr, -clip, clip) : rawExpr;
  }
  const oiRetMatch = /^r28_oi_ret_(\d+)h$/.exec(canonicalSlug);
  if (oiRetMatch) {
    const lag = Number(oiRetMatch[1]);
    const clip = R28_OI_CLIP_BPS[lag];
    const rawExpr = {
      Call: {
        operator: 'Mul',
        args: [
          { Terminal: { Constant: '10000' } },
          {
            Call: {
              operator: 'Delta',
              args: [
                { Call: { operator: 'Log', args: [{ Terminal: { Field: 'open_interest' } }] } },
                { Terminal: { Constant: String(lag) } },
              ],
            },
          },
        ],
      },
    };
    return clip ? clipFactorAst(rawExpr, -clip, clip) : rawExpr;
  }
  if (canonicalSlug === 'r28_fund_last_bps') {
    const rawExpr = {
      Call: {
        operator: 'Mul',
        args: [
          { Terminal: { Field: 'funding_last' } },
          { Terminal: { Constant: '10000' } },
        ],
      },
    };
    return clipFactorAst(rawExpr, -50, 50);
  }
  if (canonicalSlug === 'r28_fund_cum_24h' || canonicalSlug === 'r28_fund_cum_72h') {
    const win = canonicalSlug === 'r28_fund_cum_24h' ? 24 : 72;
    const clip = win === 24 ? 150 : 400;
    const fbBps = {
      Call: {
        operator: 'Mul',
        args: [
          { Terminal: { Field: 'funding_bar' } },
          { Terminal: { Constant: '10000' } },
        ],
      },
    };
    const sumExpr = {
      Call: {
        operator: 'Mul',
        args: [
          { Call: { operator: 'Mean', args: [fbBps, { Terminal: { Constant: String(win) } }] } },
          { Terminal: { Constant: String(win) } },
        ],
      },
    };
    return clipFactorAst(sumExpr, -clip, clip);
  }
  const premBpsClipped = clipFactorAst(
    {
      Call: {
        operator: 'Mul',
        args: [
          { Terminal: { Field: 'premium' } },
          { Terminal: { Constant: '10000' } },
        ],
      },
    },
    -150,
    150,
  );
  if (canonicalSlug === 'r28_prem_bps') {
    return premBpsClipped;
  }
  if (canonicalSlug === 'r28_prem_ma_24h') {
    return {
      Call: {
        operator: 'Mean',
        args: [premBpsClipped, { Terminal: { Constant: '24' } }],
      },
    };
  }
  if (canonicalSlug === 'r28_prem_diff_24h') {
    return {
      Call: {
        operator: 'Sub',
        args: [
          premBpsClipped,
          { Call: { operator: 'Mean', args: [premBpsClipped, { Terminal: { Constant: '24' } }] } },
        ],
      },
    };
  }
  return null;
}

const DEFAULT_HYPOTHESIS_BY_CATEGORY = {
  price_momentum: 'Short-to-medium horizon cross-sectional perpetual return captures liquidity-provision mean reversion vs momentum drift across 36 liquid Bybit contracts net of funding.',
  cross_sectional_macro: 'Idiosyncratic return residual relative to BTCUSDT isolates altcoin-specific positioning pressure without market-beta exposure.',
  volatility: 'Realized volatility regime and intrabar range compression modulate cross-sectional return dispersion and risk-adjusted carry.',
  funding_carry: 'Realized and current funding rate imbalances create predictable cross-sectional total-return carry and crowding unwinds over 4h-24h.',
  basis_premium: 'Perpetual mark-index premium deviation from its 24h mean measures short-horizon directional crowding and impending basis reversion.',
  open_interest: 'Open-interest expansion interacting with price return distinguishes fresh leverage entry from short-covering or liquidation cascades.',
  liquidity_microstructure: '24h turnover depth and 4h/72h turnover surges capture attention-driven liquidity inflows and transient price impact.',
};

export function buildR28FactorPayload(
  rawFactor,
  {
    factorId = `gov:factor:${R28_FACTOR_FAMILY}:${rawFactor.canonicalSlug}`,
    family = R28_FACTOR_FAMILY,
    paradigm = 'trend_alpha',
    datasetFamily = R28_DATASET_FAMILY,
    hypothesis = null,
    knownAt,
    createdAt = knownAt,
  },
) {
  const definitionSpec = {
    inputs: rawFactor.inputs,
    formula: rawFactor.formula,
    lookbackHours: rawFactor.lookbackHours,
    variable: rawFactor.variable,
    unit: rawFactor.clipBps ? 'bps' : 'dimensionless',
  };
  const definitionSpecJson = canonicalJsonBoundary(definitionSpec);
  const canonicalDefinitionDigest = computeCanonicalFactorDefinitionDigest({
    family,
    factorCategory: rawFactor.category,
    definitionSpec,
  });
  return {
    factorId,
    canonicalSlug: rawFactor.canonicalSlug,
    title: `R28 ${rawFactor.canonicalSlug} (${rawFactor.category})`,
    family,
    paradigm,
    factorCategory: rawFactor.category,
    hypothesis: hypothesis ?? DEFAULT_HYPOTHESIS_BY_CATEGORY[rawFactor.category] ?? `Audited R28 factor ${rawFactor.canonicalSlug}.`,
    definitionSpecJson,
    canonicalDefinitionDigest,
    datasetFamily,
    knownAt,
    createdAt,
  };
}

export function buildR28FactorVersionPayload(
  rawFactor,
  {
    factorId = `gov:factor:${R28_FACTOR_FAMILY}:${rawFactor.canonicalSlug}`,
    version = '1.0.0',
    factorVersionId = `gov:factor-version:${rawFactor.canonicalSlug}:${version}`,
    title = `R28 ${rawFactor.canonicalSlug} v${version}`,
    splitRef,
    studyRef = undefined,
    datasetFamily = R28_DATASET_FAMILY,
    codeRepo = 'proerror77/monday-foundry-solution',
    codeCommitSha = resolveLiveRepoCommitSha(),
    codePath = 'research-pipeline/pipeline_worker_r28_xs_dl_foundry.py',
    codeDigest = computeLiveR28WorkerSha256(),
    featureMatrixRef,
    featureMatrixDigest,
    expressionKind = null,
    expressionAstOverride = undefined,
    transformConfigOverride = null,
    horizonMappingOverride = null,
    knownAt,
    createdAt = knownAt,
  },
) {
  if (!codeCommitSha) {
    throw new Error('codeCommitSha is required when live git HEAD cannot be resolved (never use a stale hardcoded SHA default)');
  }
  if (typeof featureMatrixRef !== 'string' || !featureMatrixRef.trim()) {
    throw new Error('featureMatrixRef is required (never synthesize a fabricated <raw.npz>#tab_52 URI)');
  }
  if (FABRICATED_FRAGMENT_RE.test(featureMatrixRef)) {
    throw new Error(`Fabricated raw-dataset fragment URI is forbidden in featureMatrixRef: ${featureMatrixRef}`);
  }
  const rustAst = buildRustFactorAstForR28Slug(rawFactor.canonicalSlug);
  const effExpressionKind = expressionKind ?? (rustAst ? 'rust_factor_ast' : 'python_panel_transform');
  const exprObj = expressionAstOverride !== undefined
    ? expressionAstOverride
    : (effExpressionKind === 'rust_factor_ast'
      ? rustAst
      : {
        kind: 'python_panel_transform',
        sourceFunction: 'build_causal_xs_features_and_targets',
        variable: rawFactor.variable,
        inputs: rawFactor.inputs,
        formula: rawFactor.formula,
      });
  const expressionAstJson = exprObj === null ? undefined : canonicalJsonBoundary(exprObj);

  const transformConfig = transformConfigOverride ?? {
    featureVersion: 'r28_xs_causal_52_v1',
    derivedFeatureNames: rawFactor.derivedFeatures,
    transforms: [
      { transformId: 'cs_robust_z', kind: 'cross_sectional_robust_z', clipRange: [-4.0, 4.0], scaleFactorMad: 1.4826 },
      { transformId: 'ts_rolling_z_168h', kind: 'time_series_rolling_z', lookbackHours: 168, stdFloor: 1e-4, clipRange: [-4.0, 4.0] },
    ],
    ...(rawFactor.clipBps ? { rawClipBps: rawFactor.clipBps } : {}),
  };
  const clocks = horizonMappingOverride ?? {
    barInterval: '1h',
    lookbackHours: [rawFactor.lookbackHours, 48, 168],
    sequenceLookbackHours: 48,
    targetHorizons: ['4h', '12h', '24h'],
    purgeGapHours: 24,
    rebalanceCadenceCandidatesHours: [4, 8, 12],
  };

  const horizonMapping = {
    ...clocks,
    productionContract: r28ProductionContract(rawFactor.inputs, transformConfig),
  };
  const transformConfigJson = canonicalJsonBoundary(transformConfig);
  const horizonMappingJson = canonicalJsonBoundary(horizonMapping);
  const paramsDigest = sha256HexBoundary(canonicalJsonBoundary({ transformConfig, horizonMapping }));
  const immutabilityDigest = computeFactorVersionImmutabilityDigest({
    factorRef: factorId,
    expressionKind: effExpressionKind,
    expressionAstJson: exprObj,
    transformConfigJson: transformConfig,
    horizonMappingJson: horizonMapping,
    datasetFamily,
    splitRef,
    codeRepo,
    codeCommitSha,
    codePath,
    codeDigest,
    paramsDigest,
    featureMatrixRef,
    featureMatrixDigest,
  });

  return {
    factorVersionId,
    factorRef: factorId,
    version,
    title,
    expressionKind: effExpressionKind,
    ...(expressionAstJson !== undefined ? { expressionAstJson } : {}),
    transformConfigJson,
    horizonMappingJson,
    datasetFamily,
    splitRef,
    ...(studyRef ? { studyRef } : {}),
    codeRepo,
    codeCommitSha,
    codePath,
    codeDigest,
    paramsDigest,
    featureMatrixRef,
    featureMatrixDigest,
    immutabilityDigest,
    knownAt,
    createdAt,
  };
}

export function buildR28ModelConsumptionPayload({
  factorVersionId,
  consumerKind,
  consumerId,
  modelFamily,
  armName,
  armRecord = null,
  trainingRunResourceId,
  modelArtifactResourceId,
  artifactUri,
  artifactDigest,
  playbookProgramId,
  studyRef,
  datasetFamily = R28_DATASET_FAMILY,
  consumedFeatureNames,
  recordedAt,
}) {
  if (armRecord !== null && armRecord !== undefined) {
    if (
      armRecord.executed !== true
      || armRecord.artifactsExported !== true
      || armRecord.eligibleForModelArtifactConsumption !== true
    ) {
      throw new Error(
        `Refusing RecordModelFactorConsumption for ineligible arm "${armRecord.armName ?? armName ?? '<unknown>'}" (executed=${armRecord.executed}, artifactsExported=${armRecord.artifactsExported}, eligible=${armRecord.eligibleForModelArtifactConsumption}, exportScope=${armRecord.exportScope})`,
      );
    }
  }
  return {
    factorVersion: { type: 'FactorVersion', id: factorVersionId },
    consumerKind,
    consumerId,
    modelFamily,
    ...(armName ? { armName } : {}),
    ...(trainingRunResourceId ? { trainingRunResourceId } : {}),
    ...(modelArtifactResourceId ? { modelArtifactResourceId } : {}),
    ...(artifactUri ? { artifactUri } : {}),
    ...(artifactDigest ? { artifactDigest } : {}),
    ...(playbookProgramId ? { playbookProgram: { type: 'PlaybookProgram', id: playbookProgramId } } : {}),
    ...(studyRef ? { studyRef } : {}),
    datasetFamily,
    ...(consumedFeatureNames ? { consumedFeatureNames } : {}),
    recordedAt,
  };
}
