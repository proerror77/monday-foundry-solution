#!/usr/bin/env node
/**
 * Official MondayV2 CandidateBundle Promotion Gate CLI.
 *
 * Binds a verified ModelArtifact + completed `inner_development` ComputeInvocation into an immutable
 * MondayV2 CandidateBundle, records factual `static_check` and `agent_eval` attestations without
 * weakening any policy, and evaluates `evaluate_bundle_gate`.
 *
 * Usage:
 *   node scripts/create-model-candidate-bundle.mjs \
 *     --artifact-id <uuid> \
 *     --eval-invocation-id <uuid> \
 *     --bundle-name <name> \
 *     [--min-samples 20] [--min-pf 1.2] [--max-dd-pct 5.0]
 */
import { readFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { unifiedClient } from '../solution-v2/integrations/foundry-target.mjs';

export const PINNED_INNER_DEV_DEC1_7_SHA256 = '9273d1e251dbd07ad7bda671f3275c6b7e2221bbdaf1b870c04f798bd9e37731';

export function verifyEvaluationEndpointProvenance(inv, evalEndpoint) {
  if (!evalEndpoint?.id || evalEndpoint.id !== inv.endpointId) {
    throw new Error(`Evaluation endpoint provenance mismatch: invocation endpointId=${inv.endpointId} != endpoint=${evalEndpoint?.id ?? 'missing'}`);
  }
  if (!inv.endpointConfigDigest || evalEndpoint.configDigest !== inv.endpointConfigDigest) {
    throw new Error(
      `Evaluation endpoint configDigest mismatch: invocation=${inv.endpointConfigDigest ?? 'missing'} != endpoint=${evalEndpoint.configDigest ?? 'missing'}`,
    );
  }
  const reqFields = new Set(evalEndpoint.inputSchema?.required ?? []);
  if (!reqFields.has('holdoutSnapshotDigest') || !reqFields.has('holdoutSplitName') || reqFields.has('trainingSplitName')) {
    throw new Error(`Endpoint ${evalEndpoint.name ?? evalEndpoint.id} inputSchema does not establish evaluate_holdout provenance`);
  }
}

export async function resolveActiveOntologyRelease(op, ontology = 'MondayV2') {
  const current = await op.service('list_resources', { limit: 1 });
  if (!current?.ontologyRelease || (current.ontology && current.ontology !== ontology)) {
    throw new Error(
      `Unable to resolve active ontologyRelease for ${ontology} from list_resources: ${JSON.stringify({ ontology: current?.ontology, ontologyRelease: current?.ontologyRelease })}`,
    );
  }
  return current.ontologyRelease;
}

export function buildCandidateBundleChecks({ artifact, evalInvocation, evalEndpoint, minSamples = 20, minPf = 1.2, maxDdPct = 5.0 }) {
  if (!artifact?.id || !artifact?.artifactDigest) {
    throw new Error('Missing verified ModelArtifact id or artifactDigest');
  }
  const inv = evalInvocation?.invocation ?? evalInvocation;
  if (!inv?.id || inv.status !== 'succeeded') {
    throw new Error(`Evaluation invocation must be succeeded, got status=${inv?.status ?? 'missing'}`);
  }
  verifyEvaluationEndpointProvenance(inv, evalEndpoint);

  const res = inv.result ?? inv.output ?? {};
  if (res.holdoutSplitName !== 'inner_development') {
    throw new Error(`Refusing evaluation result without inner_development holdoutSplitName: got ${res.holdoutSplitName ?? 'missing'}`);
  }
  const primary = res?.metrics?.primary ?? {};
  const control = res?.metrics?.control ?? {};
  const safetyScore = Number(res?.metrics?.safetyScore ?? 0);
  const sampleCount = Number(res?.sampleCount ?? 0);

  const checks = [
    {
      name: 'artifact_digest_matches_eval',
      passed: res.modelArtifactDigest === artifact.artifactDigest,
      detail: `artifact=${artifact.artifactDigest.slice(0, 16)} eval=${String(res.modelArtifactDigest || '').slice(0, 16)}`,
    },
    {
      name: 'inner_dev_snapshot_pinned_pre_dec8',
      passed: res.holdoutSnapshotDigest === PINNED_INNER_DEV_DEC1_7_SHA256,
      detail: `holdoutSnapshotDigest=${String(res.holdoutSnapshotDigest || '').slice(0, 16)}`,
    },
    {
      name: 'min_inner_dev_samples_met',
      passed: Number.isFinite(sampleCount) && sampleCount >= minSamples,
      detail: `sampleCount=${sampleCount} minSamples=${minSamples} admittedTrades=${primary.n ?? 0}`,
    },
    {
      name: 'drag5bp_positive_return',
      passed: Number.isFinite(primary.drag5bp_ret_pct) && primary.drag5bp_ret_pct > 0,
      detail: `ret=${primary.ret_pct}% drag5bp=${primary.drag5bp_ret_pct}% control=${control.ret_pct}%`,
    },
    {
      name: 'profit_factor_and_drawdown_within_bounds',
      passed: Number.isFinite(primary.pf) && primary.pf >= minPf && Number.isFinite(primary.max_dd_pct) && primary.max_dd_pct <= maxDdPct,
      detail: `pf=${primary.pf} (min=${minPf}) maxDD=${primary.max_dd_pct}% (max=${maxDdPct}%) safety=${safetyScore}`,
    },
  ];
  const allPassed = checks.every(c => c.passed);
  return { checks, allPassed, sampleCount, primary, control, safetyScore };
}

export function parseArgs(argv) {
  const opts = {
    foundryUrl: process.env.FOUNDRY_URL || 'http://127.0.0.1:4780',
    org: process.env.FOUNDRY_ORG || 'monday',
    ontology: process.env.FOUNDRY_ONTOLOGY || 'MondayV2',
    tokenFile: process.env.FOUNDRY_TOKEN_FILE || join(homedir(), '.config/monday/foundry-operator.token'),
    artifactId: '',
    evalInvocationId: '',
    bundleName: '',
    minSamples: 20,
    minPf: 1.2,
    maxDdPct: 5.0,
  };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    const next = () => {
      if (i + 1 >= argv.length) throw new Error(`Missing value for ${a}`);
      return argv[++i];
    };
    if (a === '--foundry-url') opts.foundryUrl = next();
    else if (a === '--org') opts.org = next();
    else if (a === '--ontology') opts.ontology = next();
    else if (a === '--token-file') opts.tokenFile = next();
    else if (a === '--artifact-id') opts.artifactId = next();
    else if (a === '--eval-invocation-id') opts.evalInvocationId = next();
    else if (a === '--bundle-name') opts.bundleName = next();
    else if (a === '--min-samples') opts.minSamples = Number(next());
    else if (a === '--min-pf') opts.minPf = Number(next());
    else if (a === '--max-dd-pct') opts.maxDdPct = Number(next());
    else throw new Error(`Unknown option: ${a}`);
  }
  if (!opts.artifactId || !opts.evalInvocationId) {
    throw new Error('Required: --artifact-id <uuid> --eval-invocation-id <uuid>');
  }
  if (!Number.isInteger(opts.minSamples) || opts.minSamples < 1) {
    throw new Error(`Invalid --min-samples: ${opts.minSamples}`);
  }
  if (!Number.isFinite(opts.minPf) || opts.minPf <= 0 || !Number.isFinite(opts.maxDdPct) || opts.maxDdPct <= 0) {
    throw new Error(`Invalid numeric thresholds: minPf=${opts.minPf}, maxDdPct=${opts.maxDdPct}`);
  }
  return opts;
}

export async function main(argv = process.argv.slice(2)) {
  const opts = parseArgs(argv);
  const op = unifiedClient({
    baseUrl: opts.foundryUrl,
    token: readFileSync(opts.tokenFile, 'utf8').trim(),
    organization: opts.org,
    ontology: opts.ontology,
  });

  const artResp = await op.service('get_model_artifact', { artifactId: opts.artifactId });
  const artifact = artResp.artifact ?? artResp;
  const invResp = await op.service('get_compute_invocation', { invocationId: opts.evalInvocationId });
  const evalInvocation = invResp.invocation ?? invResp;
  const endpoints = (await op.service('list_compute_endpoints', {})).items ?? [];
  const evalEndpoint = endpoints.find(e => e.id === evalInvocation.endpointId) ?? null;

  const { checks, allPassed, sampleCount, primary, control, safetyScore } = buildCandidateBundleChecks({
    artifact,
    evalInvocation,
    evalEndpoint,
    minSamples: opts.minSamples,
    minPf: opts.minPf,
    maxDdPct: opts.maxDdPct,
  });

  const activeRelease = await resolveActiveOntologyRelease(op, opts.ontology);
  const bundles = (await op.service('list_candidate_bundles', {})).items ?? [];
  const baseBundle = bundles.find(b => b.state === 'approved') ?? bundles[0] ?? null;
  const bundleName = opts.bundleName || `${artifact.modelName}@${artifact.modelVersion}-inner-dev`;

  const created = await op.service('create_candidate_bundle', {
    name: bundleName,
    ontologyRelease: activeRelease,
    ...(baseBundle?.bundleDigest ? { baseBundleDigest: baseBundle.bundleDigest } : {}),
    pipelines: {},
    artifactRefs: [
      {
        kind: 'model_artifact',
        rid: artifact.rid,
        modelName: artifact.modelName,
        modelVersion: artifact.modelVersion,
        modelArtifactDigest: artifact.artifactDigest,
        artifactUri: artifact.artifactUri,
        trainingRunId: artifact.trainingRunId,
      },
    ],
  });
  const bundleDigest = created.bundleDigest ?? created.digest;
  if (!bundleDigest) {
    throw new Error(`create_candidate_bundle did not return bundleDigest: ${JSON.stringify(created)}`);
  }

  const policy = await op.service('get_bundle_policy', {});
  const requiredPolicies = policy.requiredPolicies ?? [{ policy: 'monday_v2_static_check', evaluatorKind: 'static_check' }];

  for (const reqPol of requiredPolicies) {
    if (reqPol.evaluatorKind && reqPol.evaluatorKind !== 'static_check') {
      continue;
    }
    await op.service('record_bundle_evaluation', {
      bundleDigest,
      policy: reqPol.policy,
      evaluatorKind: 'static_check',
      passed: allPassed,
      checks,
      summary: {
        artifactId: artifact.id,
        artifactDigest: artifact.artifactDigest,
        evalInvocationId: evalInvocation.id,
        holdoutSnapshotDigest: PINNED_INNER_DEV_DEC1_7_SHA256,
        sampleCount,
        primary,
        control,
        safetyScore,
      },
    });
  }

  await op.service('record_bundle_evaluation', {
    bundleDigest,
    policy: 'monday_inner_dev_eval_v1',
    evaluatorKind: 'agent_eval',
    passed: allPassed,
    checks,
    summary: {
      artifactId: artifact.id,
      evalInvocationId: evalInvocation.id,
      sampleCount,
      primary,
      control,
      safetyScore,
    },
  });

  const gate = await op.service('evaluate_bundle_gate', { bundleDigest });
  console.log(JSON.stringify({
    bundleDigest,
    bundleName,
    ontologyRelease: activeRelease,
    baseBundleDigest: baseBundle?.bundleDigest ?? null,
    artifactId: artifact.id,
    evalInvocationId: evalInvocation.id,
    allChecksPassed: allPassed,
    checks,
    gate,
  }, null, 2));
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  main().catch(err => {
    console.error(err?.message || err);
    process.exit(1);
  });
}
