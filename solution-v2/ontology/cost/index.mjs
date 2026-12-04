// Cost & Budget: compute cost, quotas, budgets, who pays, and what was used.
import { domain, entity, field, instant, number, ref, text } from '../define.mjs';

export const cost = domain('Cost', '成本与预算', 'Compute cost, quotas, budgets, cost attribution and release', [
  entity('ResourceQuota', 'Resource Quota', 'How much of one kind of resource a scope may use, has used, and has reserved', {
    id: 'quotaId',
    scopeRef: ref('CloudScope', 'quotas', 'Scope'), resourceKind: field('Kind of resource', text, true),
    limit: field('Limit', number, true), unit: field('Unit', text, true), used: field('Used', number), reserved: field('Reserved', number),
    observedAt: field('Observed at', instant), expiresAt: field('Expires at', instant),
  }),
  entity('Budget', 'Budget', 'Money that may be spent in a period, under a policy version', {
    id: 'budgetId',
    scope: field('What it is for', text, true), owner: field('Owner', text, true), currency: field('Currency', text, true), period: field('Period', text, true),
    limit: field('Limit', number, true), committed: field('Committed', number), spent: field('Spent', number), policyVersion: field('Policy version'),
  }),
  entity('UsageRecord', 'Usage Record', 'Metered use of an allocation or a job, its cost, and the receipt it comes from', {
    id: 'usageId',
    allocationRef: ref('ComputeLease', 'usage', 'Allocation'), jobRef: ref('ComputeJob', 'usage', 'Job'),
    meteredQuantity: field('Metered quantity', number, true), unit: field('Unit', text, true), period: field('Period'),
    estimatedCost: field('Estimated cost', number), actualCost: field('Actual cost', number), currency: field('Currency', text, true),
    sourceReceiptRef: ref('ExecutionReceipt', 'usage', 'Receipt it comes from'),
  }),
]);
