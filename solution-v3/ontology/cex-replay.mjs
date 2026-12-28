// Study retains its immutable pre-3.17 audit columns. New approvals belong to individual experiments.
import { count, entity, field, key, number, oneOf, reqRef, sha256, sharedField, text, ui, valueField } from './define.mjs';

const requestJson = { type: 'string', minLength: 2, maxLength: 16_384 };
const receiptJson = { type: 'string', minLength: 2, maxLength: 4_096 };
const study = {
  type: 'object', additionalProperties: false, required: ['type', 'id'],
  properties: { type: oneOf('Study'), id: key },
};
const replayUi = label => ui(label, '合约离线回测');
export const replayStudyProperties = {
  forwardDigest: valueField('前向课题、教训和双期方案摘要', 'Sha256Digest', false, replayUi('前向方案摘要')),
  forwardPlanJson: field('首期完整参数和复验期切分约定，不含事后行情', { type: 'string', maxLength: 65_536 }, false, replayUi('前向方案')),
  forwardCommittedAt: valueField('服务端冻结前向方案时间', 'UtcTimestamp', false, replayUi('前向冻结时间')),
  forwardCommittedBy: field('冻结前向方案的研究员', text, false, replayUi('前向发起人')),
  forwardPlanApprover: field('独立批准前向课题的主体', text, false, replayUi('前向课题审批人')),
  cexReplayStatus: field('历史单次回测状态（只读归档）', oneOf('requested', 'completed', 'failed'), false, replayUi('回测状态')),
  cexReplayRequestedBy: field('登记请求的认证主体', text, false, replayUi('发起人')),
  cexReplayApprovedBy: field('批准该回测进入执行阶段的独立主体', text, false, replayUi('审批人')),
  cexReplayRequestJson: field('仅含有界策略公式、冻结切分、行情摘要与模拟参数', requestJson, false, replayUi('回测配置')),
  cexReplayRequestSha256: valueField('请求原文 SHA-256', 'Sha256Digest', false, replayUi('配置摘要')),
  cexReplayEngineSha256: valueField('受控 ReplayDriver 离线程序 SHA-256', 'Sha256Digest', false, replayUi('程序摘要')),
  cexReplaySplitId: valueField('冻结的无标记训练或内部开发切分', 'EntityKey', false, replayUi('切分编号')),
  cexReplaySplitRevision: field('登记时冻结切分的修订号', { type: 'integer', minimum: 1 }, false, replayUi('切分修订号')),
  cexReplayReceiptJson: field('模拟账本与回放轨迹摘要或失败代码，不具备晋升效力', receiptJson, false, replayUi('技术回执')),
  cexReplayReceiptSha256: valueField('技术回执原文 SHA-256', 'Sha256Digest', false, replayUi('回执摘要')),
};

const run = {
  type: 'object', additionalProperties: false, required: ['type', 'id'],
  properties: { type: oneOf('ResearchRun'), id: key },
};
const arm = oneOf('guided', 'unguided_control', 'manual');
const variable = oneOf('baseline', 'latencyMs', 'threshold', 'intervalMs', 'formula');
const runField = (label, schema, required = true) => field(label, schema, required, replayUi(label));
const digest = (label, required = true) => valueField(label, 'Sha256Digest', required, replayUi(label));

export const researchRun = entity('ResearchRun', '研究实验', '课题内一组独立审批的冻结参数及其诊断结果。重复提交不创建实验，平台计算任务留在原生资源。', {
  id: 'runId',
  studyRef: reqRef('Study', 'researchRuns', '唯一所属课题，受课题试验次数预算约束', 'ResearchRunStudy', ui('所属课题', '关联关系')),
  arm: runField('实验组别', arm),
  variable: runField('相对基线的唯一变化项', variable),
  state: runField('实验审批与证据状态', oneOf('requested', 'approved', 'completed', 'failed')),
  maxTrials: runField('冻结的课题实验次数上限', count),
  studyRevision: runField('课题修订号', count),
  planDigest: digest('冻结的课题执行计划摘要'),
  requestedBy: runField('发起主体', text),
  approvedBy: runField('独立审批主体', text, false),
  datasetFamily: runField('数据集家族', text),
  splitId: runField('样本切分编号', key),
  splitRevision: runField('样本切分修订号', count),
  symbol: runField('合约代码', text),
  latencyMs: runField('模拟延迟（毫秒）', count),
  intervalMs: runField('采样周期（毫秒）', count),
  threshold: runField('触发阈值', number),
  formulaDigest: digest('公式摘要'),
  tapeSha256: digest('市场数据摘要'),
  requestSha256: digest('冻结请求摘要'),
  engineSha256: digest('回测引擎摘要'),
  requestJson: runField('冻结请求原文', requestJson),
  receiptSha256: digest('终态回执摘要', false),
  receiptJson: runField('终态回执原文', receiptJson, false),
  realizedPnlUsd: runField('模拟已实现盈亏（美元）', text, false),
  totalFeesUsd: runField('模拟费用（美元）', text, false),
  positionQty: runField('期末模拟持仓量', text, false),
  fillCount: runField('模拟成交次数', count, false),
  orderCount: runField('模拟委托次数', count, false),
  eventCount: runField('市场事件数', count, false),
  forwardReviewer: runField('前向输入独立复核人', text, false),
  forwardReviewedAt: valueField('前向输入复核时间', 'UtcTimestamp', false, replayUi('输入复核时间')),
  forwardAuditDigest: digest('前向输入审计凭证摘要', false),
  forwardPermitSha256: digest('本实验的离线签名许可文件摘要', false),
  forwardReviewDigest: digest('四份许可与输入核验记录摘要', false),
  replicationDigest: digest('事前配对方案摘要', false),
  replicationAnchorId: runField('首期实验组编号', key, false),
  replicationStudyId: runField('复验课题编号', key, false),
  adoptedDirectiveId: runField('采纳的教训编号', key, false),
  replicationFrozenAt: valueField('配对冻结时间', 'UtcTimestamp', false, replayUi('配对冻结时间')),
  replicationEvaluator: runField('独立核验人', text, false),
  replicationReceiptDigest: digest('核验的四份回执摘要', false),
  replicationAuditDigest: digest('独立核验凭证摘要', false),
  knownAt: sharedField('knownAt', true, replayUi('登记时间')),
  interfaces: {
    EvidenceBacked: { properties: { evidenceDigest: 'requestSha256', knownAt: 'knownAt' }, links: {}, actions: {} },
  },
});

const dependencies = { objectTypes: ['Study', 'ResearchRun', 'ValidationSplit', 'OperationalReview'] };
const replicationDependencies = {
  objectTypes: [...dependencies.objectTypes, 'LearningDirective', 'EvaluationReport', 'DecisionLog', 'DecisionObservation'],
};
const record = properties => ({
  type: 'object', required: Object.keys(properties), additionalProperties: false, properties,
});
function operation(apiName, description, properties) {
  const guard = 'Can' + apiName;
  const deps = replicationDependencies;
  const parameters = record(properties);
  const args = Object.fromEntries(parameters.required.map(parameter => [parameter, { parameter }]));
  return {
    action: {
      apiName, description, parameters, objectParameters: properties.study ? { study: 'Study' } : { run: 'ResearchRun' },
      submissionCriteria: [{ function: guard, arguments: args, message: description + '。请核查审批、身份、预算、冻结切分、有效边界和摘要。' }],
      function: apiName,
      typeClasses: [{ kind: 'domain', name: 'research' }],
    },
    guard: {
      apiName: guard, description: '校验是否允许' + description, parameters, dependencies: deps,
      returns: { type: 'boolean' }, typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
    },
    edit: { apiName, description, parameters, returns: apiName === 'PrecommitForwardReplication' ? study : run, edits: true, dependencies: deps },
  };
}
const identity = { run, requestSha256: sha256, engineSha256: sha256 };
const operations = [
  operation('PrecommitForwardReplication', '行情产生前冻结双期课题、教训、选样规则与单变量对照', {
    study, replicationStudyId: key, directiveId: key, engineSha256: sha256, selectionDigest: sha256,
    controlJson: requestJson, guidedJson: requestJson, replicationSplitId: key, splitRole: oneOf('train', 'inner_dev'),
  }),
  operation('VerifyForwardReplicationInputs', '独立核验两期新样本、配对方案与四份离线签名许可', {
    run, replicationDigest: sha256, auditDigest: sha256,
    permits: { type: 'array', minItems: 4, maxItems: 4, items: record({ runId: key, permitSha256: sha256 }) },
  }),
  operation('FreezeResearchReplication', '审批前冻结教训、唯一变化项、两期对照与预算', { run, directiveId: key, replicationStudyId: key }),
  operation('AttestResearchReplication', '独立核验四份模拟回执、来源与独立时段，登记外部核验凭证', { run, receiptDigest: sha256, auditDigest: sha256 }),
  operation('RequestCexReplay', '在执行中的课题预算内申请一组冻结的离线回测参数', { study, arm, variable, requestJson, engineSha256: sha256 }),
  operation('ApproveResearchRun', '由独立操作员批准指定实验和引擎摘要', identity),
  operation('RecordCexReplayResult', '为已获批的实验登记一次模拟回执或明确失败', { ...identity, receiptJson }),
];
export const replayActions = operations.map(op => op.action);
export const replayGuards = operations.map(op => op.guard);
export const replayEdits = operations.map(op => op.edit);
const research = { dependencies: replicationDependencies, typeClasses: [{ kind: 'function-kind', name: 'research' }] };
const status = oneOf('pending', 'ready', 'completed', 'failed', 'blocked');
export const replayInspection = {
  apiName: 'InspectCexReplay',
  description: '重新核验实验、审批和数据边界，返回指定实验的就绪状态或已登记的诊断回执',
  parameters: record({ runId: key }),
  returns: {
    type: 'object', additionalProperties: false, required: ['runId', 'status'],
    properties: {
      runId: key, studyId: key, state: text, status,
      requestJson, requestSha256: sha256, engineSha256: sha256, receiptJson, receiptSha256: sha256,
      replicationDigest: sha256, forwardAuditDigest: sha256, forwardPermitSha256: sha256,
    },
  },
  ...research,
};
export const compareResearchRuns = {
  apiName: 'CompareResearchRuns',
  description: '按课题对比基线与单变量实验，返回审批状态与模拟诊断证据。不得据此推断独立评估通过。',
  parameters: record({ studyId: key }),
  returns: record({
    studyId: key, status: oneOf('ok', 'blocked'),
    runs: { type: 'array', maxItems: 32, items: {
      type: 'object', additionalProperties: false, required: ['runId', 'arm', 'variable', 'status'],
      properties: {
        runId: key, arm, variable, status, latencyMs: count, intervalMs: count, threshold: number,
        formulaDigest: sha256, requestSha256: sha256, receiptSha256: sha256,
        realizedPnlUsd: text, totalFeesUsd: text, positionQty: text, fillCount: count, orderCount: count, eventCount: count,
      },
    } },
  }),
  ...research,
};

export const inspectResearchReplication = {
  apiName: 'InspectResearchReplication',
  description: '核对采纳、实际参数消费及后续时段净盈亏对照。禁止据此自动晋升或向研究评分回流。',
  parameters: record({ runId: key }),
  returns: {
    type: 'object', additionalProperties: false,
    required: ['adopted', 'consumed', 'verdict', 'reason', 'feedbackEligible'],
    properties: {
      adopted: { type: 'boolean' }, consumed: { type: 'boolean' }, feedbackEligible: { type: 'boolean' },
      verdict: oneOf('supported', 'refuted', 'inconclusive'), reason: text,
      directiveId: key, variable, replicationDigest: sha256, receiptDigest: sha256, auditDigest: sha256,
      firstNetLiftUsd: text, laterNetLiftUsd: text, forwardReviewDigest: sha256, forwardAuditDigest: sha256,
      arms: { type: 'array', maxItems: 4, items: record({ runId: key, arm, studyId: key, state: text }) },
    },
  },
  ...research, dependencies: replicationDependencies,
};
