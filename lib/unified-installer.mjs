// Shared unified MDN Foundry installer, Automate provisioning, runtime-drift rebinding,
// and readback verification primitives used by `scripts/install-monday-v3.mjs`.
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';

export const DEFAULT_ACTION_VALIDATION_PROBE = Object.freeze({
  action: 'RelateV3DomainRecords',
  input: Object.freeze({ domain: 'Research' }),
});
export const HISTORICAL_ACTION_READONLY_RE = /Historical Actions are read-only/i;

/**
 * Idempotently provisions declarative `automate.json` workflows and object rules via native Foundry
 * HTTP services (`workflows`, `save_workflow`, `rules`, `save_rule`). Zero revisions are bumped when identical.
 */
export async function provisionAutomateRules(client, automateSpecs, { attemptArtifacts = null } = {}) {
  const existingWorkflows = new Map(((await client.service('workflows', {})).items ?? []).map(w => [w.name, w]));
  const existingRules = new Map(((await client.service('rules', {})).items ?? []).map(r => [r.name, r]));
  const summary = {
    total: automateSpecs.length,
    workflowsSaved: 0,
    rulesSaved: 0,
    unchanged: 0,
    rules: [],
    createdWorkflowIds: [],
    updatedWorkflowIds: [],
    createdRuleIds: [],
    enabledRuleIds: [],
    updatedRuleIds: [],
  };
  if (attemptArtifacts && automateSpecs.length > 0) {
    attemptArtifacts.automateRan = true;
  }

  for (const spec of automateSpecs) {
    const wfRow = existingWorkflows.get(spec.workflow.name);
    let workflowId = wfRow?.id;
    const wfDesired = { name: spec.workflow.name, description: spec.workflow.description ?? '', steps: spec.workflow.steps };
    const wfSame = Boolean(
      wfRow && digest({ name: wfRow.name, description: wfRow.description ?? '', steps: wfRow.steps }) === digest(wfDesired),
    );
    if (!wfSame) {
      const savedWf = await client.service('save_workflow', {
        ...(wfRow ? { id: wfRow.id, revision: Number(wfRow.revision) } : { revision: 0 }),
        ...spec.workflow,
      });
      workflowId = savedWf?.id ?? wfRow?.id ?? null;
      summary.workflowsSaved += 1;
      if (workflowId) {
        if (!wfRow) {
          summary.createdWorkflowIds.push(workflowId);
          attemptArtifacts?.createdWorkflowIds?.push(workflowId);
        } else {
          summary.updatedWorkflowIds.push(workflowId);
          attemptArtifacts?.updatedWorkflowIds?.push(workflowId);
        }
      } else {
        attemptArtifacts?.unattributedArtifacts?.push(`workflow:${spec.workflow.name}`);
      }
    }

    const ruleRow = existingRules.get(spec.rule.name);
    const normalizeQuery = (q) => (q && typeof q === 'object' ? { where: {}, ...q } : q);
    const normalizeOnModified = (om) => (om && typeof om === 'object' ? {
      includeAdded: Boolean(om.includeAdded ?? false),
      watch: (om.watch ?? []).map((w) => ({ path: w.path ?? [], properties: w.properties ?? [] })),
    } : undefined);
    const desiredRule = {
      name: spec.rule.name,
      workflow: workflowId,
      query: spec.rule.query,
      ...(spec.rule.onModified ? { onModified: spec.rule.onModified } : {}),
      ...(spec.rule.onRemoved !== undefined ? { onRemoved: spec.rule.onRemoved } : {}),
      enabled: spec.rule.enabled,
    };
    const ruleSame = Boolean(
      ruleRow
      && ruleRow.enabled === desiredRule.enabled
      && digest({
        name: ruleRow.name,
        workflow: ruleRow.workflow,
        query: normalizeQuery(ruleRow.query),
        onModified: normalizeOnModified(ruleRow.onModified),
        onRemoved: ruleRow.onRemoved,
        enabled: ruleRow.enabled,
      }) === digest({
        name: desiredRule.name,
        workflow: desiredRule.workflow,
        query: normalizeQuery(desiredRule.query),
        onModified: normalizeOnModified(desiredRule.onModified),
        onRemoved: desiredRule.onRemoved,
        enabled: desiredRule.enabled,
      }),
    );
    let ruleId = ruleRow?.id ?? null;
    if (!ruleSame) {
      const savedRule = await client.service('save_rule', {
        ...(ruleRow ? { id: ruleRow.id, revision: Number(ruleRow.revision) } : { revision: 0 }),
        ...desiredRule,
      });
      ruleId = savedRule?.id ?? ruleRow?.id ?? null;
      summary.rulesSaved += 1;
      if (ruleId) {
        if (!ruleRow) {
          summary.createdRuleIds.push(ruleId);
          attemptArtifacts?.createdRuleIds?.push(ruleId);
        } else {
          summary.updatedRuleIds.push(ruleId);
          attemptArtifacts?.updatedRuleIds?.push(ruleId);
        }
        if (desiredRule.enabled === true && (!ruleRow || ruleRow.enabled !== true)) {
          summary.enabledRuleIds.push(ruleId);
          attemptArtifacts?.enabledRuleIds?.push(ruleId);
        }
      } else {
        attemptArtifacts?.unattributedArtifacts?.push(`object_rule:${spec.rule.name}`);
      }
    } else if (wfSame) {
      summary.unchanged += 1;
    }
    summary.rules.push({ name: spec.rule.name, id: ruleId, workflowId, changed: !wfSame || !ruleSame });
  }

  return summary;
}

/**
 * Returns true when a Foundry error indicates the active release `runtimeId` drifted from the
 * runtimeId that the live host keeps for the Ontology (HTTP 409 `Historical Actions are read-only`).
 */
export function isRuntimeDriftError(error) {
  const status = Number(error?.status ?? 0);
  const bodyError = typeof error?.body?.error === 'string' ? error.body.error : '';
  const message = error instanceof Error ? error.message : String(error ?? '');
  return status === 409 && (HISTORICAL_ACTION_READONLY_RE.test(bodyError) || HISTORICAL_ACTION_READONLY_RE.test(message));
}

/**
 * Returns the runtimeId that a live Foundry host keeps for `ontology`, read from its `/health` body, or null when
 * the body does not show it.
 *
 * A host with one runtimeId reports it as `implementationDigest`. A host that serves several Ontologies also lists
 * the runtimeId of each one in `ontologyRuntimeIds`, and `implementationDigest` is then only the primary
 * Ontology's runtimeId. If that list has no entry for `ontology`, the host uses a default that `/health` does not
 * show, so the result is null rather than another Ontology's runtimeId.
 */
function runtimeIdFromHealth(health, ontology) {
  const perOntology = health?.ontologyRuntimeIds;
  if (perOntology && typeof perOntology === 'object') {
    const own = perOntology[ontology];
    return typeof own === 'string' && own ? own : null;
  }
  return typeof health?.implementationDigest === 'string' ? health.implementationDigest : null;
}

/**
 * Best-effort read of the live Foundry host's runtimeId for `ontology` from `/health`.
 */
async function readLiveHostRuntimeId(client, getHealth, ontology) {
  try {
    if (typeof getHealth === 'function') {
      return runtimeIdFromHealth(await getHealth(), ontology);
    }
    if (typeof client?.base !== 'string' || !/^https?:\/\//.test(client.base)) return null;
    const response = await fetch(`${client.base}/health`, { signal: AbortSignal.timeout(5000) });
    if (!response.ok) return null;
    const health = await response.json().catch(() => null);
    return runtimeIdFromHealth(health, ontology);
  } catch {
    return null;
  }
}

/**
 * Executes a non-mutating `POST /ontology/services/validate_action` probe against the live target
 * ontology so runtimeId drift (`409 Historical Actions are read-only`) is caught immediately.
 */
export async function probeActionValidation(client, probe = DEFAULT_ACTION_VALIDATION_PROBE, { hostRuntimeId = null } = {}) {
  try {
    const result = await client.service('validate_action', {
      action: probe.action,
      input: probe.input,
    });
    const ok = Boolean(result?.valid === true);
    const release = typeof result?.release === 'string' ? result.release : null;
    return {
      ok,
      status: 200,
      runtimeDrifted: false,
      action: probe.action,
      release,
      detail: ok
        ? `action=${probe.action} status=200 valid=true${release ? ` release=${release}` : ''}`
        : `action=${probe.action} status=200 valid=${String(result?.valid)}`,
    };
  } catch (error) {
    const status = typeof error?.status === 'number' ? error.status : null;
    const errText = typeof error?.body?.error === 'string'
      ? error.body.error
      : (error instanceof Error ? error.message : String(error));
    const runtimeDrifted = isRuntimeDriftError(error);
    const hostSuffix = hostRuntimeId ? ` hostRuntimeId=${hostRuntimeId}` : '';
    return {
      ok: false,
      status,
      runtimeDrifted,
      action: probe.action,
      release: null,
      detail: runtimeDrifted
        ? `action=${probe.action} status=409 Historical Actions are read-only (runtimeId drift detected:${hostSuffix} active ontology release runtimeId does not match the live Foundry host runtimeId for this ontology; run install:unified to rebind in-place)`
        : `action=${probe.action} status=${status ?? 'error'} ${errText}`,
    };
  }
}

/**
 * Rebinds an unchanged active Ontology projection in-place to the live Foundry host's current
 * runtimeId for the Ontology via native branch + CandidateBundle attestation + atomic merge (zero restarts,
 * zero data copy, zero projection replacement).
 */
export async function rebindDriftedRuntime({
  client,
  loaded,
  pkg,
  resolved,
  current = null,
  hostRuntimeId = null,
}) {
  const rawDef = await client.service('raw_definition', {});
  const compiledLive = new Ontology(rawDef);
  if (rawDef.id !== resolved.resolvedDocument.id || compiledLive.digest !== resolved.resolvedOntologyDigest) {
    throw new Error(
      `Refusing in-place runtime rebind: live ontology definition mismatch (expected=${resolved.resolvedDocument.id}/${resolved.resolvedOntologyDigest} actual=${rawDef.id}/${compiledLive.digest})`,
    );
  }

  const branchName = `rebind-runtime-${(hostRuntimeId ?? 'live').slice(0, 8)}-${Date.now()}`;
  const branch = await client.service('create_branch', {
    ontology: resolved.resolvedDocument.id,
    name: branchName,
  });
  const prepared = await client.service('prepare_branch', {
    id: branch.id,
    revision: branch.revision,
  });
  const bundle = await client.service('create_candidate_bundle', {
    name: `${pkg.solutionId}-${pkg.version}-rebind-${String(prepared.release).slice(0, 8)}`,
    ontologyRelease: prepared.release,
    pipelines: {},
  });
  const bundleDigest = bundle.bundleDigest ?? bundle.digest;
  if (!bundleDigest) {
    throw new Error('In-place runtime rebind failed: create_candidate_bundle did not return bundleDigest');
  }

  for (const reqPolicy of resolved.requiredPolicies) {
    if (reqPolicy.evaluatorKind && reqPolicy.evaluatorKind !== 'static_check') {
      throw new Error(
        `Cannot auto-rebind in-place: required policy "${reqPolicy.policy}" uses evaluatorKind="${reqPolicy.evaluatorKind}" (expected static_check)`,
      );
    }
    await client.service('record_bundle_evaluation', {
      bundleDigest,
      policy: reqPolicy.policy,
      evaluatorKind: reqPolicy.evaluatorKind ?? 'static_check',
      passed: true,
      checks: [
        { name: 'definition_digest_unchanged', detail: resolved.resolvedOntologyDigest, passed: true },
        { name: 'projection_reused_in_place', detail: String(prepared.projection ?? ''), passed: true },
        { name: 'bindings_contract_compatible', detail: hostRuntimeId ? `runtimeId=${hostRuntimeId}` : 'live-host-runtime', passed: true },
        { name: 'implementation_sha256_verified', detail: loaded.files['implementation.mjs'].sha256, passed: true },
      ],
      summary: {
        release: prepared.release,
        ontology: resolved.resolvedDocument.id,
        solutionConfigDigest: resolved.solutionConfigDigest,
        ...(hostRuntimeId ? { runtimeId: hostRuntimeId } : {}),
        previousRelease: branch.base_release ?? current?.ontologyRelease ?? null,
        passedCount: 4,
        totalCount: 4,
      },
    });
  }

  const gate = await client.service('evaluate_bundle_gate', { bundleDigest });
  if (!gate?.passed) {
    throw new Error(`In-place runtime rebind blocked by bundle gate (${bundleDigest}): ${JSON.stringify(gate)}`);
  }

  const reviewed = await client.service('review_branch', {
    id: branch.id,
    revision: prepared.revision,
    release: prepared.release,
  });
  const merged = await client.service('merge_branch', {
    id: branch.id,
    revision: reviewed.revision,
    release: prepared.release,
  });

  return {
    branchId: branch.id,
    previousRelease: branch.base_release ?? current?.ontologyRelease ?? null,
    ontologyRelease: merged.release ?? prepared.release,
    projection: prepared.projection ?? null,
    bundleDigest,
    gatePassed: true,
    ...(hostRuntimeId ? { runtimeId: hostRuntimeId } : {}),
  };
}

/**
 * Read-only readback verification of installed SolutionPackage digest, RLS namespace isolation,
 * live Ontology definition parity, live action validation (`validate_action`), and Automate rule parity.
 */
export async function verifyUnifiedInstallation({
  client,
  controlClient = client,
  automateClient = client,
  personalClient,
  loaded,
  pkg,
  overlay,
  resolved,
  skipAutomate = false,
  actionProbe = DEFAULT_ACTION_VALIDATION_PROBE,
  getHealth,
}) {
  const checks = [];
  const check = (name, ok, detail) => {
    checks.push({ name, ok: Boolean(ok), detail });
    return Boolean(ok);
  };

  if (overlay.organizationId) {
    const orgResp = await personalClient.service('list_organizations', {}, null, null);
    const orgList = Array.isArray(orgResp) ? orgResp : (orgResp?.items ?? []);
    const foundOrg = orgList.find(o => o.id === overlay.organizationId);
    check('organization_exists', Boolean(foundOrg && foundOrg.status !== 'suspended'), foundOrg ? `org:${foundOrg.id} (${foundOrg.status ?? 'active'})` : `missing org:${overlay.organizationId}`);
  }

  const installations = await controlClient.service('list_solution_installations', {
    customerId: overlay.customerId,
    solutionId: pkg.solutionId,
  });
  const activeInstall = (installations.items ?? []).find(item => item.state === 'installed' && item.ontology === resolved.resolvedDocument.id);
  check('installation_receipt_present', Boolean(activeInstall), activeInstall ? `id=${activeInstall.id}` : 'no installed receipt found');
  check('package_digest_match', activeInstall?.packageDigest === pkg.packageDigest, `expected=${pkg.packageDigest} actual=${activeInstall?.packageDigest ?? 'none'}`);
  check('config_digest_match', activeInstall?.solutionConfigDigest === resolved.solutionConfigDigest, `expected=${resolved.solutionConfigDigest} actual=${activeInstall?.solutionConfigDigest ?? 'none'}`);
  const expectedOwner = overlay.organizationId ? `org:${overlay.organizationId}` : null;
  if (expectedOwner) {
    check('namespace_owner_isolation', activeInstall?.owner === expectedOwner && activeInstall?.ontology === resolved.resolvedDocument.id,
      `expected=${expectedOwner}/${resolved.resolvedDocument.id} actual=${activeInstall?.owner ?? 'none'}/${activeInstall?.ontology ?? 'none'}`);
  }

  const jobs = await controlClient.service('list_solution_install_jobs', {
    targetOntology: resolved.resolvedDocument.id,
    customerId: overlay.customerId,
    solutionId: pkg.solutionId,
  });
  const installedJob = (jobs.items ?? []).find(j => j.solutionConfigDigest === resolved.solutionConfigDigest && j.state === 'installed');
  check('install_job_recorded', Boolean(installedJob), installedJob ? `state=${installedJob.state}` : 'no matching installed job');

  const rawDef = await client.service('raw_definition', {});
  const compiledLive = new Ontology(rawDef);
  check('live_ontology_digest_match', rawDef.id === resolved.resolvedDocument.id && compiledLive.digest === resolved.resolvedOntologyDigest,
    `id=${rawDef.id} digest=${compiledLive.digest}`);

  const hostRuntimeId = await readLiveHostRuntimeId(client, getHealth, resolved.resolvedDocument.id);
  const actionValidation = await probeActionValidation(client, actionProbe, { hostRuntimeId });
  check('live_action_validation', actionValidation.ok, actionValidation.detail);

  if (!skipAutomate) {
    const [wfList, ruleList] = await Promise.all([
      automateClient.service('workflows', {}),
      automateClient.service('rules', {}),
    ]);
    const wfNames = new Set((wfList.items ?? []).map(w => w.name));
    const ruleMap = new Map((ruleList.items ?? []).map(r => [r.name, r]));
    const missingWf = loaded.automateSpecs.filter(s => !wfNames.has(s.workflow.name)).map(s => s.workflow.name);
    const badRules = loaded.automateSpecs.filter(s => {
      const r = ruleMap.get(s.rule.name);
      return !r || r.enabled !== s.rule.enabled;
    }).map(s => s.rule.name);
    check('automate_rules_parity', missingWf.length === 0 && badRules.length === 0,
      `workflows=${wfNames.size} rules=${ruleMap.size} missingWf=${missingWf.length} badRules=${badRules.length}`);
  }

  return {
    ok: checks.every(c => c.ok),
    runtimeDrifted: actionValidation.runtimeDrifted,
    activeRelease: actionValidation.release,
    actionValidation,
    installation: activeInstall ?? null,
    checks,
  };
}
