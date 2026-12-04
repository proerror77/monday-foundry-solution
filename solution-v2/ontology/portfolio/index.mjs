// Portfolio: the money and what is held with it, and how capital is allocated.
import { domain, entity, field, history, instant, lifecycle, number, oneOf, ref, sha256, text } from '../define.mjs';

export const portfolio = domain('Portfolio', '组合', 'The money and what is held with it, and how capital is allocated', [
  entity('Portfolio', 'Portfolio', 'A live or simulated portfolio: benchmark, objective, currency and status', {
    id: 'portfolioId',
    kind: field('Live or simulated', oneOf('live', 'simulated'), true), benchmark: field('Benchmark'), objective: field('Objective'),
    currency: field('Currency', text, true), status: field('Status', oneOf('active', 'frozen', 'closed')),
  }),
  entity('TradingAccount', 'Trading Account', 'An account at a venue: its mode, a reference to its permissions, its environment. No key in plain text', {
    id: 'accountId',
    venueRef: ref('ExecutionVenue', 'accounts', 'Venue'), accountMode: field('Account mode'), permissionRef: field('Reference to its permissions'),
    environmentRef: ref('DeploymentEnvironment', 'tradingAccounts', 'Environment'),
  }),
  entity('Position', 'Position', 'What the authority says an account holds of an instrument, as of when, and whether it is reconciled', {
    id: 'positionId',
    accountRef: ref('TradingAccount', 'positions', 'Account'), instrumentRef: ref('Instrument', 'positions', 'Instrument'),
    quantity: field('Quantity', number, true), price: field('Price', number), asOf: field('As of', instant, true),
    nativeSource: field('Native source', text, true), reconciliationStatus: field('Reconciliation', oneOf('reconciled', 'pending', 'mismatch', 'unknown'), true),
  }),
  entity('Balance', 'Balance', 'What the authority says an account holds of one currency, as of when, and whether it is reconciled', {
    id: 'balanceId',
    accountRef: ref('TradingAccount', 'balances', 'Account'), currency: field('Currency', text, true), equity: field('Equity', number, true),
    asOf: field('As of', instant, true), nativeSource: field('Native source', text, true),
    reconciliationStatus: field('Reconciliation', oneOf('reconciled', 'pending', 'mismatch', 'unknown'), true),
  }),
  entity('PortfolioSnapshot', 'Portfolio Snapshot', 'An immutable version of a portfolio: holdings, balances, active strategies, open orders, allocations and exposure, with its time and hash', {
    id: 'snapshotId',
    portfolioRef: history('Portfolio', 'Portfolio it is a version of'), revision: field('Revision', text, true), takenAt: field('Taken at', instant, true),
    hash: field('Hash', sha256, true), reconciled: field('Reconciled', oneOf('yes', 'no', 'unknown'), true),
  }),
  entity('CapitalAllocation', 'Capital Allocation', 'Capital actually or desirably given to a deployment: limits, currency, environment, approval or reservation', {
    id: 'allocationId',
    portfolioRef: ref('Portfolio', 'allocations', 'Portfolio'), kind: field('Actual or desired', oneOf('actual', 'desired'), true),
    amount: field('Amount', number, true), currency: field('Currency', text, true), limits: field('Limits'),
    environmentRef: ref('DeploymentEnvironment', 'allocations', 'Environment'), approvalOrReservation: field('Approval or reservation'),
  }),
  entity('AllocationProposal', 'Allocation Proposal', 'Capital and risk proposed for a strategy version in a portfolio, assessed against a current snapshot', {
    id: 'proposalId',
    versionRef: ref('StrategyVersion', 'allocationProposals', 'Strategy version'), validationRef: ref('StrategyValidation', 'allocationProposals', 'Validation it follows'),
    portfolioRef: ref('Portfolio', 'allocationProposals', 'Portfolio'), portfolioSnapshotRef: ref('PortfolioSnapshot', 'allocationProposals', 'Snapshot it is assessed against'),
    amount: field('Amount', number, true), currency: field('Currency', text, true), riskLimits: field('Risk limits'),
    state: lifecycle('Where the assessment stands', ['Requested', 'SnapshotReady', 'Assessing', 'ReviewRequired', 'Approved', 'Rejected', 'Expired', 'Blocked']),
  }),
]);
