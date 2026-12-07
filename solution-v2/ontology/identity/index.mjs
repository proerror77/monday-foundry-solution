// Identity & Access: who may use which resource, as whom, with which permissions. People, Agents and services are
// Foundry IAM principals; they are referred to, not copied. No secret is ever kept.
import { domain, entity, field, instant, list, oneOf, ref, refs, text } from '../define.mjs';

export const identity = domain('Identity', '身份与授权', 'Who may use which resource, as whom, with which permissions', [
  entity('CredentialBinding', 'Credential Binding', 'How a principal reaches a provider scope: a reference to a secret or a federated role, never the secret', {
    id: 'bindingId',
    principalRef: field('Principal in Foundry IAM', text, true), providerScopeRef: ref('CloudScope', 'credentialBindings', 'Provider scope'),
    secretRef: field('Reference to a secret'), federatedRoleRef: field('Federated role'),
    permittedOperationSet: field('Operations it permits', list(text)), expiry: field('Expires at', instant),
    rotationState: field('Rotation', oneOf('current', 'due', 'rotating', 'revoked', 'unknown')),
  }),
  entity('AccessGrant', 'Access Grant', 'A principal may use some capabilities of a resource or scope, under conditions, until it expires', {
    id: 'grantId',
    principalRef: field('Principal in Foundry IAM', text, true),
    resourceRef: ref('InfrastructureResource', 'accessGrants', 'Resource'), scopeRef: ref('CloudScope', 'accessGrants', 'Scope'),
    allowedCapabilityRefs: refs('ResourceCapability', 'accessGrants', 'Capabilities it allows', 'AccessGrantAuthorizes'),
    conditions: field('Conditions'), environmentRef: ref('DeploymentEnvironment', 'accessGrants', 'Environment'),
    expiry: field('Expires at', instant), approvalRef: field('Approval'),
  }),
]);
