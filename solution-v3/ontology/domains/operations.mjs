// 域 7：交易所运维与公告域（2 个核心对象，严格聚焦相关交易所外部接口面与公告兼容性治理）
// ExecutionVenue (Market 域锚点) <-> VenueApiSurface <-> VenueApiChangeNotice -> OperationalReview (Risk 域通用复核)
import {
  count, derivedField, domain, entity, field, list, oneOf,
  reqRef, sharedField, shortText, text, valueField,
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
  '交易所运维与公告域',
  '严格聚焦相关交易场所的官方接口能力面与经清洗过滤的高信噪比公告变更，通过 impactScope 精准匹配受波及合约类型与跨所通道，避免污染行情域或误伤无关作战令',
  [
    entity('VenueApiSurface', '交易所接口能力面', '交易场所暴露且被 Monday 真实消费的外部 REST/WS/官方公告/规范契约面（常驻运维实体，按 impactScope 绑定业务作用域与契约摘要）', {
      id: 'surfaceId',
      bitemporal: true,
      venueRef: reqRef('ExecutionVenue', 'apiSurfaces', '所属交易场所', 'VenueApiSurfaceVenue'),
      surfaceKey: valueField('场所内标准接口面标识（如 predictions-changelog、data-api-v2-openapi、announcements-api-updates、v5-api-changelog）', 'EntityKey', true),
      sourceKind: field('权威监控源类型', oneOf(
        'changelog_md', 'openapi_json', 'asyncapi_json', 'announcement_api', 'github_releases', 'github_changelog',
      ), true),
      impactScope: field('该接口能力面默认影响的业务作用域（精准匹配受波及合约类型或跨所通道，缺省按 all_venue 闭环兜底）', oneOf(...VENUE_API_IMPACT_SCOPES)),
      sourceUrl: field('权威公开文档、规范或公告接口地址', text, true),
      contractVersion: field('当前已适配协议或规范版本标识', shortText),
      consumerServices: field('受该接口面影响的前线采集或执行服务（可选运维参考）', list(shortText)),
      consumerCrates: field('关联代码模块参考标签（可选工程备注，不作 CMDB 强耦合）', list(shortText)),
      driftStatus: field('接口契约漂移与探活状态', oneOf(
        'current', 'notice_detected', 'breaking_pending', 'schema_drifted', 'probe_failed', 'unknown',
      ), true),
      lastObservedDigest: sharedField('evidenceDigest', true),
      lastCheckedAt: sharedField('knownAt', true),
      sourceSystem: sharedField('sourceSystem', true),
      noticeCount: derivedField(
        '挂载在该接口能力面上的有效公告数量',
        count,
        { op: 'linked', path: [{ link: 'changeNotices' }], aggregate: 'count' },
      ),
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

    entity('VenueApiChangeNotice', '交易所相关公告与变更', '经时间窗口与协议白名单过滤后的高信噪比交易所官方公告或规范漂移事实（按 impactScope 精准触发复核与作战令门禁，不灌入历史考古或无关协议噪声）', {
      id: 'noticeId',
      venueRef: reqRef('ExecutionVenue', 'apiChangeNotices', '发布变更公告的交易场所', 'VenueApiChangeNoticeVenue'),
      surfaceRef: reqRef('VenueApiSurface', 'changeNotices', '所属交易所接口能力面', 'VenueApiChangeNoticeSurface'),
      externalNoticeId: valueField('上游公告或变更条目的稳定外部标识', 'EntityKey', true),
      noticeKind: field('变更与公告类别', oneOf(
        'api_breaking', 'api_update', 'schema_drift', 'sdk_release', 'delisting', 'maintenance_upgrade',
      ), true),
      impactScope: field('该条公告实际影响的业务作用域（all_venue / spot / perp_futures / prediction_clob / funding_transfer）', oneOf(...VENUE_API_IMPACT_SCOPES)),
      severity: field('对 Monday 接口兼容性的破坏等级', oneOf(
        'info', 'minor', 'breaking_upcoming', 'breaking_live',
      ), true),
      mitigationStatus: field('运维与工程适配闭环处置状态', oneOf(
        'open', 'acknowledged', 'action_required', 'mitigated', 'not_applicable', 'verified',
      ), true),
      publishedAt: sharedField('eventAt', true),
      detectedAt: sharedField('knownAt', true),
      effectiveAt: valueField('公告声明的强制切换、下线或生效 UTC 时间（若已披露）', 'UtcTimestamp'),
      sourceUrl: field('官方公告、变更日志或规范原始链接', text, true),
      evidenceDigest: sharedField('evidenceDigest', true),
      sourceSystem: sharedField('sourceSystem', true),
      summary: field('公告摘要与受影响接口契约说明', text, true),
      affectedServices: field('预计受波及的前线采集或执行服务（可选运维参考）', list(shortText)),
      affectedCrates: field('预计涉及的代码模块参考标签（可选工程备注）', list(shortText)),
      remediationRef: field('完成适配或验证的 PR / Commit / 工单引用', shortText),
      triageNotes: field('运维分诊核查说明', text),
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
