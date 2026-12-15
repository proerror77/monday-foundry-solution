// Read-only inventory for MondayV2. This command never authorizes or invokes compute.
import { readAgents, verifyExecutionServer, verifyInventoryServer } from '../research-pipeline/agents_reader.mjs';
import { matchesInference } from '../research-pipeline/inference.mjs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { existsSync, realpathSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { endpointIssue, readback } from '../research-pipeline/evolve_registry.mjs';
import { readBearerToken, unifiedClient } from '../solution-v2/integrations/foundry-target.mjs';

const roles = {
  training: ['optimizer', 'gpu_compute'],
  evaluation: ['optimizer', 'gpu_compute', 'ml_model'],
  inference: ['ml_model'],
};

// Historical evidence uses the completed attempt's lease. The prospective lease below stays Authorized.
async function trainingEvidence(foundry, targets, endpoint) {
  const { attemptDirectory, artifactId } = targets;
  if (attemptDirectory === undefined && artifactId === undefined) return 'not_checked';
  if (!attemptDirectory || !artifactId || !endpoint) return 'incomplete';
  await readback(foundry, attemptDirectory, artifactId, { studyId: targets.study, endpoint });
  return 'verified_attempt';
}

export async function inspectCompute({ readAgents, foundry, teamId, serverId, executionServerId, targets, now = Date.now() }) {
  verifyInventoryServer(readAgents, teamId, serverId, foundry.base);
  if (executionServerId !== undefined) {
    if (executionServerId === serverId) throw new Error('Use a separate execution connection');
    verifyExecutionServer(readAgents, teamId, executionServerId, foundry.base);
  }

  const limit = 200;
  const kinds = [...new Set(Object.values(roles).flat())];
  const pages = await Promise.all(kinds.map(async kind => {
    const { items } = await foundry.service('list_compute_endpoints', { kind, status: 'active', limit });
    return { kind, items };
  }));
  const truncatedKinds = pages.filter(page => page.items.length >= limit).map(page => page.kind);
  const endpoints = pages.flatMap(page => page.items.filter(item => item.kind === page.kind));
  const issues = [];
  const ids = new Set();
  for (const [role, kinds] of Object.entries(roles)) {
    const id = targets[role];
    const endpoint = endpoints.find(item => item.id === id);
    if (!id) issues.push(role + '_unselected');
    else if (!endpoint && kinds.some(kind => truncatedKinds.includes(kind))) issues.push(role + '_inventory_incomplete');
    else if (!endpoint || endpoint.status !== 'active' || !kinds.includes(endpoint.kind)) issues.push(role + '_unavailable');
    else if (ids.has(id)) issues.push(role + '_shared_endpoint');
    else {
      ids.add(id);
      const issue = endpointIssue(endpoint, role);
      if (issue) issues.push(role + '_' + issue);
      else if (role === 'inference' && !matchesInference(endpoint)) issues.push('inference_incompatible_adapter');
    }
  }

  const leaseStates = {};
  let validLease = false;
  let cursor;
  do {
    const page = await foundry.query({ type: 'ComputeLease', limit: 100, cursor });
    for (const { properties: lease } of page.items) {
      leaseStates[lease.state] = (leaseStates[lease.state] ?? 0) + 1;
      if (targets.lease && targets.study && lease.leaseId === targets.lease &&
          lease.studyRef === targets.study && lease.state === 'Authorized' && Date.parse(lease.expiresAt) > now) {
        validLease = true;
      }
    }
    cursor = page.cursor;
  } while (cursor);
  if (!validLease) issues.push('authorized_study_lease_required');

  const training = issues.some(issue => issue.startsWith('training_'))
    ? undefined : endpoints.find(item => item.id === targets.training);
  const evidence = await trainingEvidence(foundry, targets, training);
  if (evidence === 'incomplete') issues.push('training_evidence_incomplete');
  return {
    trainingEvidence: evidence,
    connection: 'read_only',
    executionConnection: executionServerId === undefined ? 'not_checked' : 'verified',
    inventorySource: 'direct_foundry_research',
    endpoints: endpoints.map(({ id, kind, status }) => ({ id, kind, status })),
    truncatedKinds,
    leaseStates,
    issues,
  };
}

export async function inventoryMain(args) {
  const [teamId, serverId] = args;
  const env = process.env;
  try {
    if (!teamId || !serverId) throw new Error('Provide an Agents team ID and server ID');
    const foundry = unifiedClient({
      baseUrl: env.FOUNDRY_URL || 'http://127.0.0.1:4780',
      token: readBearerToken({ tokenFile: env.FOUNDRY_RESEARCH_TOKEN_FILE || join(homedir(), '.config/monday/foundry-research.token') }),
      organization: 'monday',
      ontology: 'MondayV2',
    });
    const report = await inspectCompute({
      readAgents, foundry, teamId, serverId, executionServerId: env.MONDAY_EVOLVE_SERVER_ID,
      targets: {
        training: env.MONDAY_TRAINING_ENDPOINT_ID,
        attemptDirectory: env.MONDAY_TRAINING_ATTEMPT_DIR,
        artifactId: env.MONDAY_TRAINING_ARTIFACT_ID,
        evaluation: env.MONDAY_DEVELOPMENT_ENDPOINT_ID,
        inference: env.MONDAY_RESEARCH_INFERENCE_ENDPOINT_ID,
        study: env.MONDAY_STUDY_ID,
        lease: env.MONDAY_LEASE_ID,
      },
    });
    console.log(JSON.stringify(report, null, 2));
    if (report.issues.length) process.exitCode = 2;
  } catch {
    console.error('Inventory unavailable. Check the team, server, namespace, reader credentials and Foundry access.');
    process.exitCode = 1;
  }
}

if (process.argv[1] && existsSync(process.argv[1]) && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  await inventoryMain(process.argv.slice(2));
}
