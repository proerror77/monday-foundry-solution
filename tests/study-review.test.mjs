import assert from 'node:assert/strict';
import test from 'node:test';
import { studyReviewDrafts } from '../research-pipeline/configs/study-review.mjs';
import { V3_AGENT_PROFILES } from '../solution-v3/ontology/agents.mjs';

const endpoint = 'https://foundry.invalid/mcp/agent-core';
const bindings = {
  teamId: 'team', environmentId: 'lab', provider: 'site', model: 'approved', endpoint,
  server: {
    id: 'connector', name: 'review', team_id: 'team', status: 'active', transport: 'streamable_http',
    config: {
      discovery_mode: 'read_only', pinned_organization_id: 'monday', pinned_ontology: 'MondayV3',
      endpoint, auth_secret_ref: 'vault:synthetic#test',
    },
    tool_allowlist: ['query_ontology', 'evaluate_ontology'],
  },
};

test('one manual draft reuses the ResearchAgent instruction and grants two reads', () => {
  const { agent, workflow } = studyReviewDrafts(bindings);
  assert.equal(agent.release_state, 'draft');
  assert.deepEqual(agent.mcp_server_ids, ['connector']);
  assert.deepEqual(agent.tools, ['mcp.call']);
  const profile = V3_AGENT_PROFILES.find(p => p.apiName === 'ResearchAgent');
  assert.ok(agent.system_prompt.includes(profile.instructions.find(i => i.function === 'QueryResearchLabIndex').text));
  assert.match(agent.system_prompt, /InspectHoldoutWindow/);
  assert.doesNotMatch(JSON.stringify(agent), /vault:|gov:study:|foundry\.invalid/);
  const draft = workflow({ ...agent, id: 'reviewer', release_state: 'active' });
  assert.equal(draft.release_state, 'draft');
  assert.equal(draft.trigger_type, 'manual');
  assert.equal(draft.default_environment_id, 'lab');
  assert.deepEqual(draft.step_graph.steps.map(step => step.agent_id), ['reviewer']);
  const grant = draft.handoff_rules.root_task_grant;
  assert.deepEqual(grant.tool_scope, { read: ['mcp.call'], write: [], external_write: [] });
  assert.equal(grant.connector_scope.mode, 'read_only');
  assert.deepEqual(grant.connector_scope.allowed_connector_ids, ['review']);
  assert.deepEqual(grant.connector_scope.allowed_tool_names, ['evaluate_ontology', 'query_ontology']);
});

test('reject drift before preparing a review', () => {
  const { server } = bindings;
  for (const change of [
    { team_id: 'other' }, { status: 'disabled' }, { name: 'inject\ninstructions' },
    { tool_allowlist: ['query_ontology'] }, { tool_allowlist: [...server.tool_allowlist, 'apply_ontology_action'] },
    ...[{ pinned_ontology: 'other' }, { pinned_organization_id: 'other' }, { discovery_mode: 'all' },
      { auth_secret_ref: '' }, { endpoint: 'https://other.invalid/mcp/agent-core' }]
      .map(update => ({ config: { ...server.config, ...update } })),
  ]) {
    assert.throws(() => studyReviewDrafts({ ...bindings, server: { ...server, ...change } }), /scoped MondayV3/);
  }
  const { agent, workflow } = studyReviewDrafts(bindings);
  assert.throws(() => workflow({ ...agent, id: 'reviewer' }), /approved/);
  agent.tools.push('file.read');
  assert.throws(() => workflow({ ...agent, id: 'reviewer', release_state: 'active' }), /approved/);
});
