// One offline diagnostic per Study. The worker reads only approved requests.
import { field, key, oneOf, sha256, text, ui, valueField } from './define.mjs';

const requestJson = { type: 'string', minLength: 2, maxLength: 16_384 };
const receiptJson = { type: 'string', minLength: 2, maxLength: 4_096 };
const study = {
  type: 'object', additionalProperties: false, required: ['type', 'id'],
  properties: { type: oneOf('Study'), id: key },
};
const replayUi = label => ui(label, '合约离线回测');
export const replayStudyProperties = {
  cexReplayStatus: field('回测请求与终态，实际可运行性由 InspectCexReplay 实时核验', oneOf('requested', 'completed', 'failed'), false, replayUi('回测状态')),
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

const dependencies = { objectTypes: ['Study', 'ValidationSplit', 'OperationalReview'] };
const record = properties => ({
  type: 'object', required: Object.keys(properties), additionalProperties: false, properties,
});
function operation(apiName, description, properties) {
  const guard = 'Can' + apiName;
  const parameters = record({ study, ...properties });
  const args = Object.fromEntries(parameters.required.map(parameter => [parameter, { parameter }]));
  return {
    action: {
      apiName, description, parameters, objectParameters: { study: 'Study' },
      submissionCriteria: [{ function: guard, arguments: args, message: description + '。请核查审批、身份、冻结切分、有效边界和摘要。' }],
      function: apiName,
      typeClasses: [{ kind: 'domain', name: 'research' }],
    },
    guard: {
      apiName: guard, description: '校验是否允许' + description, parameters, dependencies,
      returns: { type: 'boolean' }, typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
    },
    edit: { apiName, description, parameters, returns: study, edits: true, dependencies },
  };
}
const operations = [
  operation('RequestCexReplay', '在课题审批前冻结一份 Bybit 或 Binance 合约离线回测请求', { requestJson, engineSha256: sha256 }),
  operation('RecordCexReplayResult', '为已获批的离线回测登记一次模拟回执或明确失败', { requestSha256: sha256, engineSha256: sha256, receiptJson }),
];
export const replayActions = operations.map(op => op.action);
export const replayGuards = operations.map(op => op.guard);
export const replayEdits = operations.map(op => op.edit);
export const replayInspection = {
  apiName: 'InspectCexReplay',
  description: '重新核验课题、审批和数据边界，返回离线回测的就绪状态或已登记的技术回执',
  parameters: record({ studyId: key }),
  returns: {
    type: 'object', additionalProperties: false, required: ['studyId', 'status'],
    properties: {
      studyId: key, state: text, status: oneOf('none', 'pending', 'ready', 'completed', 'failed', 'blocked'),
      requestJson, requestSha256: sha256, engineSha256: sha256, receiptJson, receiptSha256: sha256,
    },
  },
  dependencies, typeClasses: [{ kind: 'function-kind', name: 'research' }],
};
