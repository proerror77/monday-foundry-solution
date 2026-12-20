// MondayV3 (v3.1.0) Machinery Process Models (5 active lifecycles, zero dead process logs).
// Covers Study (research), TradingMandate (frontline Rust dispatch), PositionGroup (multi-leg lifecycle),
// OperationalReview (anomaly resolution), and DecisionLog (closed-loop outcome verification).

const edge = (from, to, action, subject, requires) => [
  from,
  to,
  ...(action ? [{ action, execution: { subject, ...(requires?.length ? { requires } : {}) } }] : []),
];
const same = (pairs, action, subject, requires) => pairs.map(([from, to]) => edge(from, to, action, subject, requires));

const process = (name, displayName, type, terminal, transitions, { property = 'state', dwell = {}, subprocesses = [], metrics } = {}) => ({
  name,
  displayName,
  type,
  property,
  terminal,
  dwell,
  transitions,
  subprocesses,
  ...(metrics ? { metrics } : {}),
});

export const V3_MACHINERY = [
  process('ResearchLifecycle', '研究课题演进日志', 'Study', ['Concluded', 'Stopped'], [
    [null, 'Proposed'],
    ...same([
      ['Proposed', 'Planning'],
      ['AwaitingPlanApproval', 'Planning'],
      ['Reviewing', 'Planning'],
      ['Blocked', 'Planning'],
      ['Planning', 'AwaitingPlanApproval'],
      ['AwaitingPlanApproval', 'Executing'],
      ['AwaitingPlanApproval', 'RunningOnCloud'],
      ['Executing', 'RunningOnCloud'],
      ['RunningOnCloud', 'AwaitingEvidence'],
      ['Executing', 'AwaitingEvidence'],
      ['AwaitingEvidence', 'Executing'],
      ['RunningOnCloud', 'Reviewing'],
      ['Executing', 'Reviewing'],
      ['AwaitingEvidence', 'Reviewing'],
      ['Executing', 'Blocked'],
      ['RunningOnCloud', 'Blocked'],
      ['AwaitingEvidence', 'Blocked'],
      ['Reviewing', 'Concluded'],
      ['Proposed', 'Stopped'],
      ['Planning', 'Stopped'],
      ['AwaitingPlanApproval', 'Stopped'],
      ['Executing', 'Stopped'],
      ['RunningOnCloud', 'Stopped'],
      ['AwaitingEvidence', 'Stopped'],
      ['Reviewing', 'Stopped'],
      ['Blocked', 'Stopped'],
    ], 'AdvanceStudyState', 'study'),
    ['Concluded', null],
    ['Stopped', null],
  ], {
    dwell: { AwaitingPlanApproval: 86_400, RunningOnCloud: 3 * 86_400, AwaitingEvidence: 7 * 86_400, Blocked: 3 * 86_400 },
    metrics: {
      node: { label: '研究课题数', aggregation: { op: 'count' } },
      edge: { label: '状态跃迁数', aggregation: { op: 'count' } },
    },
  }),

  process('FrontlineMandateLifecycle', '前线驻场作战令演进日志', 'TradingMandate', ['Retired'], [
    [null, 'Draft'],
    [null, 'ShadowProbing'],
    [null, 'PaperSimulating'],
    ...same([
      ['Draft', 'ShadowProbing'],
      ['Draft', 'AwaitingApproval'],
      ['ShadowProbing', 'PaperSimulating'],
      ['ShadowProbing', 'AwaitingApproval'],
      ['PaperSimulating', 'AwaitingApproval'],
      ['PausedByRegimeOrRisk', 'ShadowProbing'],
      ['PausedByRegimeOrRisk', 'PaperSimulating'],
      ['PausedByRegimeOrRisk', 'AwaitingApproval'],
      ['ActivationFailed', 'AwaitingApproval'],
      ['Suspended', 'AwaitingApproval'],
      ['LiveGuarded', 'PausedByRegimeOrRisk'],
      ['PaperSimulating', 'PausedByRegimeOrRisk'],
      ['ShadowProbing', 'PausedByRegimeOrRisk'],
    ], 'TransitionTradingMandate', 'mandate'),
    edge('AwaitingApproval', 'Authorized', 'ApproveMandate', 'mandate'),
    edge('AwaitingApproval', 'Draft', 'RejectMandate', 'mandate'),
    edge('Authorized', 'Activating', 'ActivateMandate', 'mandate'),
    edge('Activating', 'ShadowProbing', 'RecordMandateActivated', 'mandate'),
    edge('Activating', 'PaperSimulating', 'RecordMandateActivated', 'mandate'),
    edge('Activating', 'LiveGuarded', 'RecordMandateActivated', 'mandate'),
    edge('Activating', 'ActivationFailed', 'RecordMandateActivationFailed', 'mandate'),
    ...same([
      ['Authorized', 'SuspensionRequested'],
      ['LiveGuarded', 'SuspensionRequested'],
      ['PaperSimulating', 'SuspensionRequested'],
      ['ShadowProbing', 'SuspensionRequested'],
      ['PausedByRegimeOrRisk', 'SuspensionRequested'],
      ['ActivationFailed', 'SuspensionRequested'],
    ], 'RequestSuspendMandate', 'mandate'),
    edge('SuspensionRequested', 'Suspended', 'RecordMandateSuspended', 'mandate'),
    ...same([
      ['Draft', 'RetirementRequested'],
      ['AwaitingApproval', 'RetirementRequested'],
      ['Authorized', 'RetirementRequested'],
      ['ShadowProbing', 'RetirementRequested'],
      ['PaperSimulating', 'RetirementRequested'],
      ['LiveGuarded', 'RetirementRequested'],
      ['Suspended', 'RetirementRequested'],
      ['PausedByRegimeOrRisk', 'RetirementRequested'],
      ['ActivationFailed', 'RetirementRequested'],
    ], 'RequestRetireMandate', 'mandate'),
    edge('RetirementRequested', 'Retired', 'RecordMandateRetired', 'mandate'),
  ], {
    dwell: { AwaitingApproval: 86_400, Activating: 900, ActivationFailed: 1800, SuspensionRequested: 900, PausedByRegimeOrRisk: 14_400 },
    metrics: {
      node: { label: '驻场作战令数', aggregation: { op: 'count' } },
      edge: { label: '派发跃迁数', aggregation: { op: 'count' } },
    },
  }),

  process('MultiLegPositionGroupLifecycle', '多腿头寸包协同日志', 'PositionGroup', ['Closed'], [
    [null, 'Opening'],
    [null, 'BalancedActive'],
    ...same([
      ['Opening', 'BalancedActive'],
      ['Opening', 'LegImbalanced'],
      ['BalancedActive', 'LegImbalanced'],
      ['LegImbalanced', 'BalancedActive'],
      ['LegImbalanced', 'Unwinding'],
      ['BalancedActive', 'RebalancingMargin'],
      ['RebalancingMargin', 'BalancedActive'],
      ['RebalancingMargin', 'Unwinding'],
      ['BalancedActive', 'Unwinding'],
      ['Unwinding', 'Closed'],
    ], 'AdvancePositionGroup', 'positionGroup'),
  ], {
    dwell: { Opening: 300, LegImbalanced: 60, RebalancingMargin: 1800, Unwinding: 900 },
    metrics: {
      node: { label: '多腿头寸包数', aggregation: { op: 'count' } },
    },
  }),

  process('OperationalReviewLifecycle', '异常复核工单处置日志', 'OperationalReview', ['resolved', 'dismissed'], [
    [null, 'pending_review'],
    ...same([
      ['pending_review', 'acknowledged'],
      ['pending_review', 'investigating'],
      ['pending_review', 'hard_blocked'],
      ['acknowledged', 'investigating'],
      ['investigating', 'mitigated'],
      ['investigating', 'hard_blocked'],
      ['investigating', 'dismissed'],
      ['hard_blocked', 'investigating'],
      ['mitigated', 'investigating'],
      ['mitigated', 'hard_blocked'],
      ['mitigated', 'resolved'],
      ['investigating', 'resolved'],
      ['pending_review', 'dismissed'],
      ['acknowledged', 'dismissed'],
    ], 'AdvanceOperationalReview', 'review'),
  ], {
    property: 'status',
    dwell: { pending_review: 3600, investigating: 14_400, hard_blocked: 86_400 },
    metrics: {
      node: { label: '异常复核工单数', aggregation: { op: 'count' } },
    },
  }),

  process('DecisionClosedLoop', '决策闭环核验日志', 'DecisionLog', ['verified', 'expired'], [
    [null, 'pending_observation'],
    ['pending_observation', 'ready_for_review'],
    edge('pending_observation', 'verified', 'ConfirmTradingDecisionOutcome', 'decision'),
    edge('ready_for_review', 'verified', 'ConfirmTradingDecisionOutcome', 'decision'),
    ['pending_observation', 'expired'],
    ['ready_for_review', 'expired'],
  ], {
    dwell: { ready_for_review: 3 * 86_400 },
    metrics: { node: { label: '闭环决策档案数', aggregation: { op: 'count' } } },
  }),
];

/**
 * Compiles `V3_MACHINERY` into a deterministic lookup table keyed by objectType and actionName,
 * so runtime FSM submission guards stay 1:1 aligned with the declared Machinery state graph.
 */
export function buildMachineryTransitionMap(processes = V3_MACHINERY) {
  const map = {};
  for (const proc of processes) {
    const edges = {};
    const byAction = {};
    for (const entry of proc.transitions) {
      const [from, to, meta] = entry;
      if (from == null || to == null) continue;
      if (!edges[from]) edges[from] = [];
      if (!edges[from].includes(to)) edges[from].push(to);
      const action = meta?.action;
      if (action) {
        if (!byAction[action]) byAction[action] = {};
        if (!byAction[action][from]) byAction[action][from] = [];
        if (!byAction[action][from].includes(to)) byAction[action][from].push(to);
      }
    }
    map[proc.type] = {
      name: proc.name,
      property: proc.property ?? 'state',
      terminal: [...(proc.terminal ?? [])],
      edges,
      byAction,
    };
  }
  return map;
}

export const V3_MACHINERY_TRANSITIONS = buildMachineryTransitionMap(V3_MACHINERY);
