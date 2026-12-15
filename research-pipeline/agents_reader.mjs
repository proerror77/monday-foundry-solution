// Read only the native Agents job and MCP connection records. Never invoke a tool here.
import { execFileSync } from 'node:child_process';
import { homedir } from 'node:os';
import { join } from 'node:path';

const inventoryTools = ['ontology_list_compute_endpoints', 'ontology_list_training_runs', 'ontology_list_model_artifacts'];
// Match MDN Agents FOUNDRY_COMPUTE_ML_LOOP_REQUIRED_TOOLS. Release tools stay outside this profile.
export const executionTools = Object.freeze([
  'ontology_complete_training_run', 'ontology_create_candidate_bundle', 'ontology_get_compute_invocation',
  'ontology_get_model_artifact', 'ontology_get_training_run', 'ontology_invoke_compute_endpoint',
  'ontology_list_compute_endpoints', 'ontology_reconcile_compute_invocation',
  'ontology_record_bundle_evaluation', 'ontology_register_model_artifact', 'ontology_register_training_run',
]);

export function readAgents(path) {
  const reader = process.env.MDN_AGENTS_SITE_READ || join(homedir(), '.local/share/mdn-agents-local/bin/site-read');
  try {
    return JSON.parse(execFileSync(reader, [path], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], timeout: 15000 }));
  } catch {
    // Neither a failed command nor malformed JSON should expose the response or credentials.
    throw new Error('Agents read unavailable');
  }
}

function verifyServer(reader, teamId, serverId, foundryBase, tools, role, optionalTool) {
  if (!teamId || !serverId || !foundryBase) throw new Error('Missing Agents connection identity');
  const teamPath = '/api/teams/' + encodeURIComponent(teamId) + '/mcp-servers';
  const servers = reader(teamPath);
  const matches = Array.isArray(servers) ? servers.filter(row => row?.id === serverId && row.team_id === teamId) : [];
  const [server] = matches;
  const config = server?.config;
  const allowed = server?.tool_allowlist;
  const expected = optionalTool && Array.isArray(allowed) && allowed.includes(optionalTool) ? [...tools, optionalTool] : tools;
  if (matches.length !== 1 || server.status !== 'active' || server.transport !== 'streamable_http' ||
      config?.pinned_ontology !== 'MondayV2' || config.pinned_organization_id !== 'monday' ||
      config.endpoint !== foundryBase + '/mcp' || typeof config.auth_secret_ref !== 'string' ||
      !/^vault:\S+$/.test(config.auth_secret_ref) || !Array.isArray(allowed) ||
      allowed.length !== expected.length || !expected.every(tool => allowed.includes(tool))) {
    throw new Error('Expected a dedicated MondayV2 ' + role + ' connection with the exact tool set');
  }
  const health = reader(teamPath + '/' + encodeURIComponent(serverId) + '/health');
  const checks = health?.checks;
  if (health?.healthy !== true || health.server_id !== server.id || health.team_id !== server.team_id ||
      health.status !== server.status || checks?.auth_secret_resolved !== true || checks.endpoint_reachable !== true ||
      checks.pinned_ontology !== config.pinned_ontology || checks.pinned_organization_id !== config.pinned_organization_id ||
      checks.transport !== server.transport || checks.tool_allowlist_count !== allowed.length) {
    throw new Error('Agents could not verify the pinned Foundry connection');
  }
}

export function verifyInventoryServer(reader, teamId, serverId, foundryBase) {
  verifyServer(reader, teamId, serverId, foundryBase, inventoryTools, 'registry reader');
}

export function verifyExecutionServer(reader, teamId, serverId, foundryBase) {
  verifyServer(reader, teamId, serverId, foundryBase, executionTools, 'execution', 'ontology_probe_compute_endpoint');
}
