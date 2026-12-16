// MondayV3 atomic governance edit Functions.
// Follows exact @mdn-foundry/engine edit staging contract:
//   return context.edit(resultRef, async (graph) => { ... graph.create / graph.edit / graph.link ... });
// Strictly §7.3 pure governance: zero live order placement, zero live risk limit mutation,
// zero signing, zero external I/O, zero Node imports (self-contained RFC-4634 SHA-256).

const SOURCE_MIRROR_KEY_RE = /^(?:src|sync|ledger|rollup|mirror):/i;

const REVIEWABLE_TARGET_LINK = {
  DataQualityReport: { prop: 'dataQualityReportRef', link: 'OperationalReviewDataQualityReport' },
  Opportunity: { prop: 'opportunityRef', link: 'OperationalReviewOpportunity' },
  SearchSession: { prop: 'searchSessionRef', link: 'OperationalReviewSearchSession' },
  StrategyDeployment: { prop: 'deploymentRef', link: 'OperationalReviewDeployment' },
  ReconciliationCase: { prop: 'reconciliationCaseRef', link: 'OperationalReviewReconciliationCase' },
  RiskIncident: { prop: 'riskIncidentRef', link: 'OperationalReviewRiskIncident' },
  Position: { prop: 'positionRef', link: 'OperationalReviewPosition' },
  Balance: { prop: 'balanceRef', link: 'OperationalReviewBalance' },
  PortfolioSnapshot: { prop: 'portfolioSnapshotRef', link: 'OperationalReviewPortfolioSnapshot' },
};

// Exact mirror of @mdn-foundry/engine/packages/core/identity.js `canonical` + `digest` (zero imports).
function canonicalJson(value) {
  const normalize = (item) => {
    if (Array.isArray(item)) return item.map(normalize);
    if (item && typeof item === 'object') {
      return Object.fromEntries(
        Object.entries(item)
          .filter(([, v]) => v !== undefined)
          .sort(([left], [right]) => left.localeCompare(right, 'en'))
          .map(([k, v]) => [k, normalize(v)]),
      );
    }
    return item;
  };
  return JSON.stringify(normalize(value));
}

const SHA256_K = [
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
  0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
  0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
  0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
  0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
  0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

function sha256Hex(str) {
  const bytes = new TextEncoder().encode(str);
  const bitLen = bytes.length * 8;
  const paddedLen = Math.ceil((bytes.length + 9) / 64) * 64;
  const buf = new Uint8Array(paddedLen);
  buf.set(bytes);
  buf[bytes.length] = 0x80;
  const view = new DataView(buf.buffer);
  view.setUint32(paddedLen - 8, Math.floor(bitLen / 0x100000000), false);
  view.setUint32(paddedLen - 4, bitLen >>> 0, false);

  let h0 = 0x6a09e667; let h1 = 0xbb67ae85; let h2 = 0x3c6ef372; let h3 = 0xa54ff53a;
  let h4 = 0x510e527f; let h5 = 0x9b05688c; let h6 = 0x1f83d9ab; let h7 = 0x5be0cd19;
  const w = new Uint32Array(64);

  for (let offset = 0; offset < paddedLen; offset += 64) {
    for (let i = 0; i < 16; i += 1) w[i] = view.getUint32(offset + i * 4, false);
    for (let i = 16; i < 64; i += 1) {
      const s0 = ((w[i - 15] >>> 7) | (w[i - 15] << 25)) ^ ((w[i - 15] >>> 18) | (w[i - 15] << 14)) ^ (w[i - 15] >>> 3);
      const s1 = ((w[i - 2] >>> 17) | (w[i - 2] << 15)) ^ ((w[i - 2] >>> 19) | (w[i - 2] << 13)) ^ (w[i - 2] >>> 10);
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) >>> 0;
    }
    let a = h0; let b = h1; let c = h2; let d = h3;
    let e = h4; let f = h5; let g = h6; let h = h7;
    for (let i = 0; i < 64; i += 1) {
      const S1 = ((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7));
      const ch = (e & f) ^ (~e & g);
      const temp1 = (h + S1 + ch + SHA256_K[i] + w[i]) >>> 0;
      const S0 = ((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10));
      const maj = (a & b) ^ (a & c) ^ (b & c);
      const temp2 = (S0 + maj) >>> 0;
      h = g; g = f; f = e; e = (d + temp1) >>> 0;
      d = c; c = b; b = a; a = (temp1 + temp2) >>> 0;
    }
    h0 = (h0 + a) >>> 0; h1 = (h1 + b) >>> 0; h2 = (h2 + c) >>> 0; h3 = (h3 + d) >>> 0;
    h4 = (h4 + e) >>> 0; h5 = (h5 + f) >>> 0; h6 = (h6 + g) >>> 0; h7 = (h7 + h) >>> 0;
  }
  return [h0, h1, h2, h3, h4, h5, h6, h7].map((n) => n.toString(16).padStart(8, '0')).join('');
}

function nativeDigest(value) {
  return sha256Hex(canonicalJson(value));
}

function resolveOperationalReviewId(reviewId, target) {
  if (!reviewId.endsWith(':')) return reviewId;
  const safeTargetId = String(target.id).replace(/[^A-Za-z0-9._:/-]+/g, '_');
  const candidate = `${reviewId}${target.type}:${safeTargetId}`;
  if (candidate.length <= 200) return candidate;
  const suffix = sha256Hex(`${reviewId}\0${target.type}\0${target.id}`).slice(0, 16);
  return `${candidate.slice(0, 183)}:${suffix}`;
}

function assertGovernanceKey(type, id) {
  if (typeof id === 'string' && SOURCE_MIRROR_KEY_RE.test(id)) {
    throw new Error(`Single-writer violation: ${type} key "${id}" is reserved for read-only source pipelines`);
  }
}

async function tryRead(objects, ref) {
  try {
    return await objects.read(ref);
  } catch {
    return null;
  }
}

async function queryAll(objects, spec, maxPages = 1000) {
  const items = [];
  let cursor;
  for (let page = 0; page < maxPages; page += 1) {
    const res = await objects.query({ ...spec, limit: spec.limit ?? 100, ...(cursor ? { cursor } : {}) });
    if (Array.isArray(res?.items)) items.push(...res.items);
    cursor = res?.cursor;
    if (!cursor) break;
  }
  return items;
}

export function createEdits({ domainRelations }) {
  function transitionDeployment({ deployment, toState, receipt, externalDeploymentId }, context) {
    return context.edit(deployment, async (graph) => {
      const dep = await graph.read(deployment);
      const patch = { state: toState };
      let receiptObservedAt = null;
      if (receipt) {
        const rec = await graph.read(receipt);
        receiptObservedAt = rec.properties?.observedAt ?? null;
        patch.lastReceiptRef = receipt.id;
      }
      if (toState === 'Activating') patch.desiredState = 'active';
      if (toState === 'SuspensionRequested') patch.desiredState = 'suspended';
      if (toState === 'RetirementRequested') patch.desiredState = 'retired';
      if (toState === 'Active') {
        patch.observedState = 'active';
        patch.observedAt = receiptObservedAt ?? new Date().toISOString();
      } else if (toState === 'Suspended') {
        patch.observedState = 'suspended';
        patch.observedAt = receiptObservedAt ?? new Date().toISOString();
      } else if (toState === 'Retired') {
        patch.observedState = 'retired';
        patch.observedAt = receiptObservedAt ?? new Date().toISOString();
      } else if (toState === 'Unknown' || toState === 'ActivationFailed') {
        patch.observedState = 'unknown';
        patch.observedAt = receiptObservedAt ?? new Date().toISOString();
      }
      if (externalDeploymentId) patch.externalDeploymentId = externalDeploymentId;
      if (toState === 'AwaitingPortfolioRisk' && dep.properties.state === 'Suspended') {
        patch.desiredState = 'active';
        if (context.principal?.owner) patch.requestedBy = context.principal.owner;
      }
      await graph.edit(deployment, dep.revision, patch);
      if (receipt) {
        // StrategyDeploymentLastReceipt has source cardinality `one`; unlink any previous receipt edge first.
        const existingLinks = await graph.follow(deployment, 'lastReceipt');
        let alreadyLinked = false;
        for (const item of existingLinks) {
          if (item.ref.id === receipt.id) {
            alreadyLinked = true;
          } else {
            await graph.unlink({ type: 'StrategyDeploymentLastReceipt', from: deployment, to: item.ref });
          }
        }
        if (!alreadyLinked) {
          await graph.link({ type: 'StrategyDeploymentLastReceipt', from: deployment, to: receipt });
        }
      }
    });
  }

  return {
    RelateV3DomainRecords({ domain }, context) {
      const specs = domainRelations.filter((r) => r.domain === domain);
      const anchor = { type: 'OperationalReview', id: `relate:${domain}` };
      return context.edit(anchor, async (graph) => {
        for (const spec of specs) {
          const rows = await queryAll(graph, { type: spec.type, limit: 100 });
          for (const row of rows) {
            const raw = row.properties?.[spec.key];
            const targetIds = spec.many ? (Array.isArray(raw) ? raw : []) : (raw ? [raw] : []);
            if (!targetIds.length) continue;
            const current = await graph.follow(row.ref, spec.name);
            const existing = new Set(current.map((item) => item.ref.id));
            for (const targetId of targetIds) {
              if (existing.has(targetId)) continue;
              const targetRef = { type: spec.to, id: targetId };
              if (await tryRead(graph, targetRef)) {
                await graph.link({ type: spec.link, from: row.ref, to: targetRef });
              }
            }
          }
        }
      });
    },

    UpdateOpportunityCostAssumption(
      { opportunity, expectedRevision, venueFeeBps, networkFeeBps, slippageBps, totalCostBps, coverage },
      context,
    ) {
      return context.edit(opportunity, async (graph) => {
        const current = await graph.read(opportunity);
        const before = current.properties?.costBreakdown ?? {};
        await graph.edit(opportunity, expectedRevision, {
          costBreakdown: {
            ...before,
            venueFeeBps,
            networkFeeBps,
            slippageBps,
            totalCostBps,
            coverage,
          },
          estimatedCostBps: totalCostBps,
          costCoverage: coverage,
        });
      });
    },

    OpenOperationalReview({ reviewId, target, reason, recommendations }, context) {
      assertGovernanceKey('OperationalReview', reviewId);
      const binding = REVIEWABLE_TARGET_LINK[target.type];
      if (!binding) throw new Error(`Type ${target.type} does not implement Reviewable`);
      const actor = context.principal?.owner ?? 'monday-automate';
      const effectiveReviewId = resolveOperationalReviewId(reviewId, target);
      const reviewRef = { type: 'OperationalReview', id: effectiveReviewId };

      return context.edit(reviewRef, async (graph) => {
        await graph.read(target);
        const existing = await tryRead(graph, reviewRef);
        if (!existing) {
          const props = {
            reviewId: effectiveReviewId,
            title: `Operational review for ${target.type}:${target.id}`,
            targetType: target.type,
            targetId: target.id,
            [binding.prop]: target.id,
            status: 'pending_review',
            assessment: reason,
            ...(recommendations ? { recommendations } : {}),
            openedBy: actor,
            openedAt: new Date().toISOString(),
          };
          await graph.create(reviewRef, props);
          await graph.link({ type: binding.link, from: reviewRef, to: target });
        }
      });
    },

    RecordDataExposure({ exposureId, study, datasetVersion, split, rangeFrom, rangeTo, purpose, exposedAt }, context) {
      assertGovernanceKey('DataExposureRecord', exposureId);
      const actor = context.principal?.owner ?? 'unknown';
      const ref = { type: 'DataExposureRecord', id: exposureId };
      const isHoldout = /^(?:holdout_scored|sealed_holdout|holdout)$/i.test(purpose);
      const classification = {
        sensitivity: isHoldout ? 'RESTRICTED' : 'INTERNAL',
        compartments: isHoldout ? ['SEALED_HOLDOUT'] : [],
      };

      return context.edit(ref, async (graph) => {
        await graph.read(study);
        await graph.read(datasetVersion);
        if (split) await graph.read(split);
        await graph.create(ref, {
          exposureId,
          title: `Exposure ${study.id} on ${datasetVersion.id} (${purpose})`,
          principalRef: actor,
          studyRef: study.id,
          datasetVersionRef: datasetVersion.id,
          ...(split ? { splitRef: split.id } : {}),
          rangeFrom,
          rangeTo,
          purpose,
          exposedAt: exposedAt ?? new Date().toISOString(),
          dataClassification: classification,
        });
        await graph.link({ type: 'DataExposureRecordStudy', from: ref, to: study });
        await graph.link({ type: 'DataExposureRecordDatasetVersion', from: ref, to: datasetVersion });
        if (split) await graph.link({ type: 'DataExposureRecordSplit', from: ref, to: split });
      });
    },

    AdvanceStudyState({ study, toState }, context) {
      return context.edit(study, async (graph) => {
        const current = await graph.read(study);
        await graph.edit(study, current.revision, { state: toState });
      });
    },

    SubmitResearchPlan({ planVersionId, study, version, codeDigest, addressedDirectiveRefs, complianceRationale }, context) {
      assertGovernanceKey('ResearchPlanVersion', planVersionId);
      const actor = context.principal?.owner ?? 'research-agent';
      const planRef = { type: 'ResearchPlanVersion', id: planVersionId };
      return context.edit(planRef, async (graph) => {
        const st = await graph.read(study);
        await graph.create(planRef, {
          planVersionId,
          title: `Plan ${version} for ${study.id}`,
          studyRef: study.id,
          version,
          proposedBy: actor,
          codeDigest,
          addressedDirectiveRefs,
          complianceRationale,
          approvalState: 'proposed',
        });
        await graph.link({ type: 'ResearchPlanVersionStudy', from: planRef, to: study });
        for (const dId of addressedDirectiveRefs ?? []) {
          const dRef = { type: 'LearningDirective', id: dId };
          if (await tryRead(graph, dRef)) {
            await graph.link({ type: 'ResearchPlanVersionAddressedDirectives', from: planRef, to: dRef });
          }
        }
        await graph.edit(study, st.revision, { state: 'AwaitingPlanApproval' });
      });
    },

    HoldComputeBudgetReservation({ lease }, context) {
      return context.edit(lease, async (graph) => {
        const l = await graph.read(lease);
        const budgetRef = { type: 'Budget', id: l.properties.budgetRef };
        const b = await graph.read(budgetRef);
        await graph.edit(budgetRef, b.revision, {
          reservedAmount: (b.properties.reservedAmount ?? 0) + l.properties.estimatedCost,
        });
        await graph.edit(lease, l.revision, { state: 'BudgetReserved' });
      });
    },

    CommitComputeBudgetReservation({ lease }, context) {
      return context.edit(lease, async (graph) => {
        const l = await graph.read(lease);
        await graph.edit(lease, l.revision, { state: 'Allocated' });
      });
    },

    ReleaseComputeBudgetReservation({ lease }, context) {
      return context.edit(lease, async (graph) => {
        const l = await graph.read(lease);
        const budgetRef = { type: 'Budget', id: l.properties.budgetRef };
        const b = await tryRead(graph, budgetRef);
        if (b) {
          await graph.edit(budgetRef, b.revision, {
            reservedAmount: Math.max(0, (b.properties.reservedAmount ?? 0) - l.properties.estimatedCost),
          });
        }
        await graph.edit(lease, l.revision, { state: 'Released' });
      });
    },

    AdvanceComputeLeaseState({ lease, toState }, context) {
      return context.edit(lease, async (graph) => {
        const l = await graph.read(lease);
        await graph.edit(lease, l.revision, { state: toState });
      });
    },

    AdvanceStrategyValidation({ validation, toState, conclusion }, context) {
      return context.edit(validation, async (graph) => {
        const v = await graph.read(validation);
        const patch = { state: toState };
        if (conclusion) patch.conclusion = conclusion;
        else if (toState === 'EligibleForPortfolioReview') patch.conclusion = 'eligible';
        else if (toState === 'Rejected') patch.conclusion = 'rejected';
        else if (toState === 'NeedsEvidence') patch.conclusion = 'needs_evidence';
        await graph.edit(validation, v.revision, patch);
      });
    },

    AdvanceAllocationProposal({ proposal, toState }, context) {
      return context.edit(proposal, async (graph) => {
        const p = await graph.read(proposal);
        await graph.edit(proposal, p.revision, { state: toState });
      });
    },

    RecordExecutionReceipt(input, context) {
      assertGovernanceKey('ExecutionReceipt', input.receiptId);
      const ref = { type: 'ExecutionReceipt', id: input.receiptId };
      return context.edit(ref, async (graph) => {
        const existing = await tryRead(graph, ref);
        if (!existing) {
          await graph.create(ref, { ...input });
        }
      });
    },

    ApproveDeployment({ deployment, approval }, context) {
      return context.edit(deployment, async (graph) => {
        const dep = await graph.read(deployment);
        const app = await graph.read(approval);
        await graph.edit(deployment, dep.revision, {
          approvalRef: approval.id,
          riskAssessmentRef: app.properties.assessmentRef,
          state: 'Authorized',
        });
        await graph.link({ type: 'StrategyDeploymentApproval', from: deployment, to: approval });
      });
    },

    TransitionStrategyDeployment: transitionDeployment,
    SubmitDeploymentForRisk: (input, context) => transitionDeployment({ ...input, toState: 'AwaitingPortfolioRisk' }, context),
    SubmitDeploymentForApproval: (input, context) => transitionDeployment({ ...input, toState: 'AwaitingApproval' }, context),
    ActivateStrategy: (input, context) => transitionDeployment({ ...input, toState: 'Activating' }, context),
    RecordDeploymentActivated: (input, context) => transitionDeployment({ ...input, toState: 'Active' }, context),
    RecordDeploymentActivationFailed: (input, context) => transitionDeployment({ ...input, toState: 'ActivationFailed' }, context),
    RequestSuspendDeployment: (input, context) => transitionDeployment({ ...input, toState: 'SuspensionRequested' }, context),
    RecordDeploymentSuspended: (input, context) => transitionDeployment({ ...input, toState: 'Suspended' }, context),
    RequestResume: (input, context) => transitionDeployment({ ...input, toState: 'AwaitingPortfolioRisk' }, context),
    RequestRetireDeployment: (input, context) => transitionDeployment({ ...input, toState: 'RetirementRequested' }, context),
    RecordDeploymentRetired: (input, context) => transitionDeployment({ ...input, toState: 'Retired' }, context),
    StartDeploymentReconciliation: (input, context) => transitionDeployment({ ...input, toState: 'Reconciling' }, context),

    AdvanceRiskIncident({ incident, toState }, context) {
      return context.edit(incident, async (graph) => {
        const cur = await graph.read(incident);
        await graph.edit(incident, cur.revision, { state: toState });
      });
    },

    AdvanceReconciliationCase({ reconciliationCase, toState }, context) {
      return context.edit(reconciliationCase, async (graph) => {
        const cur = await graph.read(reconciliationCase);
        await graph.edit(reconciliationCase, cur.revision, { state: toState });
      });
    },

    ConfirmTradingDecisionOutcome({ decision, revision, observation, assessment, lesson, appliesWhen }, context) {
      const reviewer = context.principal?.owner ?? 'independent-evaluator';
      return context.edit(decision, async (graph) => {
        await graph.read(decision);
        const o = await graph.read(observation);
        const obsRev = o.revision ?? 1;
        // Exact SHA-256 over canonical observation.properties matching DecisionLoopEngine.verifyPriorLesson!
        const obsDigest = nativeDigest(o.properties);

        await graph.edit(decision, revision, {
          state: 'verified',
          observationRef: observation.id,
          outcome: {
            assessment,
            lesson,
            appliesWhen,
            actualMetrics: o.properties.metrics ?? {},
            observationRevision: obsRev,
            observationDigest: obsDigest,
            reviewer,
            reviewedAt: new Date().toISOString(),
          },
        });
        await graph.link({ type: 'DecisionLogObservation', from: decision, to: observation });
      });
    },
  };
}
