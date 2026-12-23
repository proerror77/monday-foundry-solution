// 域 7：交易所运维与公告域（2 个核心对象，严格聚焦相关交易所外部接口面与公告兼容性治理）
// ExecutionVenue (Market 域锚点) <-> VenueApiSurface <-> VenueApiChangeNotice -> OperationalReview (Risk 域通用复核)
import {
  count, derivedField, domain, entity, field, list, oneOf,
  reqRef, sharedField, shortText, text, ui, valueField,
} from '../define.mjs';
import { reviewableImpl } from '../interfaces.mjs';

export const VENUE_API_IMPACT_SCOPES = [
  'all_venue',
  'spot',
  'perp_futures',
  'prediction_clob',
  'funding_transfer',
];

export const operationsDomain = domain(
  'Operations',
  '交易所接口与公告运维',
  '严格聚焦相关交易场所的官方接口能力面与经清洗过滤的高信噪比公告变更，通过 impactScope 精准匹配受波及合约类型与跨所通道，避免污染行情域或误伤无关作战令',
  [
    entity('VenueApiSurface', '交易所接口能力面', '交易场所暴露且被 Monday 真实消费的外部 REST/WS/官方公告/规范契约面（常驻运维实体，按 impactScope 绑定业务作用域与契约摘要）', {
      id: 'surfaceId',
      bitemporal: true,
      venueRef: reqRef('ExecutionVenue', 'apiSurfaces', '所属交易场所', 'VenueApiSurfaceVenue', ui('所属交易场所', '关联关系')),
      surfaceKey: valueField('场所内标准接口面标识（如 predictions-changelog、data-api-v2-openapi、announcements-api-updates、v5-api-changelog）', 'EntityKey', true, ui('接口面代号', '接口契约状态', { prominent: true })),
      driftStatus: field('接口契约漂移与探活状态', oneOf(
        'current', 'notice_detected', 'breaking_pending', 'schema_drifted', 'probe_failed', 'unknown',
      ), true, ui('契约探活状态', '接口契约状态', { prominent: true })),
      impactScope: field('该接口能力面默认影响的业务作用域（精准匹配受波及合约类型或跨所通道，缺省按 all_venue 闭环兜底）', oneOf(...VENUE_API_IMPACT_SCOPES), false, ui('影响业务范围', '接口契约状态')),
      sourceKind: field('权威监控源类型', oneOf(
        'changelog_md', 'openapi_json', 'asyncapi_json', 'announcement_api', 'github_releases', 'github_changelog',
      ), true, ui('监控源类型', '接口契约状态')),
      contractVersion: field('当前已适配协议或规范版本标识', shortText, false, ui('已适配协议版本', '接口契约状态')),
      noticeCount: derivedField(
        '挂载在该接口能力面上的有效公告数量',
        count,
        { op: 'linked', path: [{ link: 'changeNotices' }], aggregate: 'count' },
        ui('有效变更公告数', '接口契约状态'),
      ),
      sourceUrl: field('权威公开文档、规范或公告接口地址', text, true, ui('官方文档/接口 URL', '消费方与来源')),
      consumerServices: field('受该接口面影响的前线采集或执行服务（可选运维参考）', list(shortText), false, ui('关联采集/执行服务', '消费方与来源')),
      consumerCrates: field('关联代码模块参考标签（可选工程备注，不作 CMDB 强耦合）', list(shortText), false, ui('关联 Rust/Python 模块', '消费方与来源')),
      lastCheckedAt: sharedField('knownAt', true, ui('最近巡检时间', '时间与证据', { prominent: true })),
      sourceSystem: sharedField('sourceSystem', true, ui('巡检采集源', '时间与证据')),
      lastObservedDigest: sharedField('evidenceDigest', true, ui('契约快照 SHA-256', '时间与证据')),
      interfaces: {
        EvidenceBacked: {
          properties: {
            evidenceDigest: 'lastObservedDigest',
            sourceSystem: 'sourceSystem',
            knownAt: 'lastCheckedAt',
          },
          links: {},
          actions: {},
        },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('VenueApiChangeNotice', '交易所接口变更公告', '经时间窗口与协议白名单过滤后的高信噪比交易所官方公告或规范漂移事实（按 impactScope 精准触发复核与作战令门禁，不灌入历史考古或无关协议噪声）', {
      id: 'noticeId',
      venueRef: reqRef('ExecutionVenue', 'apiChangeNotices', '发布变更公告的交易场所', 'VenueApiChangeNoticeVenue', ui('发布交易场所', '关联关系')),
      surfaceRef: reqRef('VenueApiSurface', 'changeNotices', '所属交易所接口能力面', 'VenueApiChangeNoticeSurface', ui('所属接口能力面', '关联关系')),
      noticeKind: field('变更与公告类别', oneOf(
        'api_breaking', 'api_update', 'schema_drift', 'sdk_release', 'delisting', 'maintenance_upgrade',
      ), true, ui('变更类别', '影响评估')),
      severity: field('对 Monday 接口兼容性的破坏等级', oneOf(
        'info', 'minor', 'breaking_upcoming', 'breaking_live',
      ), true, ui('兼容性破坏等级', '影响评估', { prominent: true })),
      mitigationStatus: field('运维与工程适配闭环处置状态', oneOf(
        'open', 'acknowledged', 'action_required', 'mitigated', 'not_applicable', 'verified',
      ), true, ui('适配处置状态', '影响评估', { prominent: true })),
      impactScope: field('该条公告实际影响的业务作用域（all_venue / spot / perp_futures / prediction_clob / funding_transfer）', oneOf(...VENUE_API_IMPACT_SCOPES), false, ui('受波及业务范围', '影响评估')),
      effectiveAt: valueField('公告声明的强制切换、下线或生效 UTC 时间（若已披露）', 'UtcTimestamp', false, ui('强制生效时间', '影响评估')),
      summary: field('公告摘要与受影响接口契约说明', text, true, ui('公告摘要与影响说明', '公告详情与处置')),
      sourceUrl: field('官方公告、变更日志或规范原始链接', text, true, ui('官方公告原文链接', '公告详情与处置')),
      remediationRef: field('完成适配或验证的 PR / Commit / 工单引用', shortText, false, ui('适配修复 PR/工单', '公告详情与处置')),
      triageNotes: field('运维分诊核查说明', text, false, ui('分诊核查备注', '公告详情与处置')),
      affectedServices: field('预计受波及的前线采集或执行服务（可选运维参考）', list(shortText), false, ui('受波及服务', '公告详情与处置')),
      affectedCrates: field('预计涉及的代码模块参考标签（可选工程备注）', list(shortText), false, ui('受波及代码模块', '公告详情与处置')),
      externalNoticeId: valueField('上游公告或变更条目的稳定外部标识', 'EntityKey', true, ui('上游公告原始 ID', '时间与证据')),
      publishedAt: sharedField('eventAt', true, ui('官方发布时间', '时间与证据')),
      detectedAt: sharedField('knownAt', true, ui('巡检捕获时间', '时间与证据')),
      sourceSystem: sharedField('sourceSystem', true, ui('巡检采集源', '时间与证据')),
      evidenceDigest: sharedField('evidenceDigest', true, ui('原文证据 SHA-256', '时间与证据')),
      interfaces: {
        PointInTimeObservation: {
          properties: {
            eventAt: 'publishedAt',
            knownAt: 'detectedAt',
            evidenceDigest: 'evidenceDigest',
            sourceSystem: 'sourceSystem',
          },
          links: {},
          actions: {},
        },
        RiskBearing: { properties: { riskState: 'mitigationStatus' }, links: {}, actions: {} },
        Reviewable: reviewableImpl('reviews'),
      },
    }),
  ],
);
