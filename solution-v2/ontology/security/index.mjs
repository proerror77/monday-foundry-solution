// Security: access, service security, keys and incidents. People, Agents and services are Foundry IAM principals, and
// credentials and grants belong to the Identity Domain.
import { domain, entity, field, history, instant, lifecycle, oneOf, ref, refs, text } from '../define.mjs';

export const security = domain('Security', '安全', 'Access, service security, keys and the handling of incidents', [
  entity('SecurityPolicy', 'Security Policy', 'A policy on environment isolation, network egress, key rotation, access or running versions', {
    id: 'policyId',
    kind: field('Kind', oneOf('environment_isolation', 'network_egress', 'key_rotation', 'access', 'running_version'), true),
    version: field('Version', text, true), scope: field('What it applies to', text, true), rules: field('Rules', text, true),
  }),
  entity('SecurityObservation', 'Security Observation', 'A login, IAM or credential event, unusual egress, an image or dependency, or deployment drift, with its source and time', {
    id: 'observationId',
    kind: field('Kind', oneOf('login', 'iam', 'credential', 'egress', 'image', 'dependency', 'deployment_drift'), true),
    resourceRef: history('InfrastructureResource', 'Resource it is about'), serviceDeploymentRef: history('ServiceDeployment', 'Deployment it is about'),
    detail: field('Detail'), observedAt: field('Observed at', instant, true), source: field('Source', text, true),
  }),
  entity('SecurityIncident', 'Security Incident', 'A security event: severity, what it touches, evidence, isolation and recovery, and receipts', {
    id: 'incidentId', objectScope: null,
    severity: field('Severity', oneOf('low', 'medium', 'high', 'critical'), true), scope: field('What it touches', text, true), evidence: field('Evidence', text, true),
    observationRefs: refs('SecurityObservation', 'incidents', 'Observations'), receiptRefs: refs('ExecutionReceipt', 'securityIncidents', 'Receipts of what was done'),
    state: lifecycle('Where the response stands', ['Detected', 'Contained', 'Investigating', 'MitigationRequested', 'Mitigated', 'Verified', 'Closed']),
  }),
]);
