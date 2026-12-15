// Read-only inventory for MondayV2. This command never authorizes or invokes compute.
import { execFileSync } from 'node:child_process';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { existsSync, realpathSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { endpointIssue, readback } from '../research-pipeline/evolve_registry.mjs';
import { readBearerToken, unifiedClient } from '../solution-v2/integrations/foundry-target.mjs';

const tools = ['ontology_list_compute_endpoints', 'ontology_list_training_runs', 'ontology_list_model_artifacts'];
const roles = {
  training: ['optimizer', 'gpu_compute'],
  evaluation: ['optimizer', 'gpu_compute', 'ml_model'],
  inference: ['optimizer', 'ml_model'],
};

// Historical evidence uses the completed attempt's lease. The prospective lease below stays Authorized.
async function trainingEvidence(foundry, targets, endpoint) {
  const { attemptDirectory, artifactId } = targets;
  if (attemptDirectory === undefined && artifactId === undefined) return 'not_checked';
  if (!attemptDirectory || !artifactId || !endpoint) return 'incomplete';
  await readback(foundry, attemptDirectory, artifactId, { studyId: targets.study, endpoint });
  return 'verified_attempt';
}

export async function inspectCompute({ readAgents, foundry, teamId, serverId, targets, now = Date.now() }) {
  const teamPath = '/api/teams/' + encodeURIComponent(teamId) + '/mcp-servers';
  const server = readAgents(teamPath).find(row => row.id === serverId && row.team_id === teamId);
  const config = server?.config;
  if (server?.status !== 'active' || server.transport !== 'streamable_http' ||
      config?.pinned_ontology !== 'MondayV2' || config.pinned_organization_id !== 'monday' ||
      config.endpoint !== foundry.base + '/mcp' || !config.auth_secret_ref?.startsWith('vault:') ||
      server.tool_allowlist?.length !== tools.length || !tools.every(tool => server.tool_allowlist.includes(tool))) {
    throw new Error('Expected a dedicated MondayV2 registry reader with the three inventory tools');
  }
  const health = readAgents(teamPath + '/' + encodeURIComponent(serverId) + '/health');
  if (health.healthy !== true || health.checks?.auth_secret_resolved !== true ||
      health.checks.endpoint_reachable !== true || health.checks.pinned_ontology !== 'MondayV2') {
    throw new Error('Agents could not verify the pinned Foundry connection');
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
    inventorySource: 'direct_foundry_research',
    endpoints: endpoints.map(({ id, kind, status }) => ({ id, kind, status })),
    truncatedKinds,
    leaseStates,
    issues,
  };
}

if (process.argv[1] && existsSync(process.argv[1]) && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [teamId, serverId] = process.argv.slice(2);
  const env = process.env;
  try {
    if (!teamId || !serverId) throw new Error('Provide an Agents team ID and server ID');
    const reader = env.MDN_AGENTS_SITE_READ || join(homedir(), '.local/share/mdn-agents-local/bin/site-read');
    const foundry = unifiedClient({
      baseUrl: env.FOUNDRY_URL || 'http://127.0.0.1:4780',
      token: readBearerToken({ tokenFile: env.FOUNDRY_RESEARCH_TOKEN_FILE || join(homedir(), '.config/monday/foundry-research.token') }),
      organization: 'monday',
      ontology: 'MondayV2',
    });
    const report = await inspectCompute({
      readAgents: path => JSON.parse(execFileSync(reader, [path], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] })),
      foundry, teamId, serverId,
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
