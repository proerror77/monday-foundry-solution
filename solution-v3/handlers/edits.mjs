// MondayV3 atomic governance edit Functions.
// Strictly §7.3 pure governance: zero live order placement, zero live risk limit mutation,
// zero signing, zero external I/O.

const SOURCE_MIRROR_KEY_RE = /^(?:src|sync|ledger|rollup|mirror):/i;

const REVIEWABLE_TARGET_LINK = {
  DataQualityReport: { prop: 'dataQualityReportRef', link: 'OperationalReviewDataQualityReport' },
  Opportunity: { prop: 'opportunityRef', link: 'OperationalReviewOpportunity' },
  SearchSession: { prop: 'searchSessionRef', link: 'OperationalReviewSearchSession' },
  StrategyDeployment: { prop: 'deploymentRef', link: 'OperationalReviewDeployment' },
  ReconciliationCase: { prop: 'reconciliationCaseRef', link: 'OperationalReviewReconciliationCase' },
  RiskIncident: { prop: 'riskIncidentRef', link: 'OperationalReviewRiskIncident' },
};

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

export function createEdits({ domainRelations }) {
  return {
    async RelateV3DomainRecords({ domain }, context) {
      const specs = domainRelations.filter((r) => r.domain === domain);
      let linked = 0;
      await context.edit(async (graph) => {
        for (const spec of specs) {
          const rows = (await graph.query({ type: spec.type, limit: 100 })).items ?? [];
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
                linked += 1;
              }
            }
          }
        }
      });
      return { domain, linked };
    },

    async OpenOperationalReview({ reviewId, target, reason, recommendations }, context) {
      assertGovernanceKey('OperationalReview', reviewId);
      const binding = REVIEWABLE_TARGET_LINK[target.type];
      if (!binding) throw new Error(`Type ${target.type} does not implement Reviewable`);
      const actor = context.principal?.owner ?? 'monday-automate';
      const reviewRef = { type: 'OperationalReview', id: reviewId };

      await context.edit(async (graph) => {
        await graph.read(target);
        const existing = await tryRead(graph, reviewRef);
        if (!existing) {
          const props = {
            reviewId,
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
      return reviewRef;
    },

    async RecordDataExposure({ exposureId, study, datasetVersion, split, rangeFrom, rangeTo, purpose, exposedAt }, context) {
      assertGovernanceKey('DataExposureRecord', exposureId);
      const actor = context.principal?.owner ?? 'unknown';
      const ref = { type: 'DataExposureRecord', id: exposureId };
      const isHoldout = /^(?:holdout_scored|sealed_holdout|holdout)$/i.test(purpose);
      const classification = {
        sensitivity: isHoldout ? 'RESTRICTED' : 'INTERNAL',
        compartments: isHoldout ? ['SEALED_HOLDOUT'] : [],
      };

      await context.edit(async (graph) => {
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
      return ref;
    },

    async AdvanceStudyState({ study, toState }, context) {
      await context.edit(async (graph) => {
        const current = await graph.read(study);
        await graph.update(study, current.revision, { state: toState });
      });
      return study;
    },

    async SubmitResearchPlan({ planVersionId, study, version, codeDigest, addressedDirectiveRefs, complianceRationale }, context) {
      assertGovernanceKey('ResearchPlanVersion', planVersionId);
      const actor = context.principal?.owner ?? 'research-agent';
      const planRef = { type: 'ResearchPlanVersion', id: planVersionId };
      await context.edit(async (graph) => {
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
        await graph.update(study, st.revision, { state: 'AwaitingPlanApproval' });
      });
      return planRef;
    },

    async HoldComputeBudgetReservation({ lease }, context) {
      await context.edit(async (graph) => {
        const l = await graph.read(lease);
        const budgetRef = { type: 'Budget', id: l.properties.budgetRef };
        const b = await graph.read(budgetRef);
        await graph.update(budgetRef, b.revision, {
          reservedAmount: (b.properties.reservedAmount ?? 0) + l.properties.estimatedCost,
        });
        await graph.update(lease, l.revision, { state: 'BudgetReserved' });
      });
      return lease;
    },

    async CommitComputeBudgetReservation({ lease }, context) {
      await context.edit(async (graph) => {
        const l = await graph.read(lease);
        await graph.update(lease, l.revision, { state: 'Allocated' });
      });
      return lease;
    },

    async ReleaseComputeBudgetReservation({ lease }, context) {
      await context.edit(async (graph) => {
        const l = await graph.read(lease);
        const budgetRef = { type: 'Budget', id: l.properties.budgetRef };
        const b = await tryRead(graph, budgetRef);
        if (b) {
          await graph.update(budgetRef, b.revision, {
            reservedAmount: Math.max(0, (b.properties.reservedAmount ?? 0) - l.properties.estimatedCost),
          });
        }
        await graph.update(lease, l.revision, { state: 'Released' });
      });
      return lease;
    },

    async AdvanceComputeLeaseState({ lease, toState }, context) {
      await context.edit(async (graph) => {
        const l = await graph.read(lease);
        await graph.update(lease, l.revision, { state: toState });
      });
      return lease;
    },

    async AdvanceStrategyValidation({ validation, toState, conclusion }, context) {
      await context.edit(async (graph) => {
        const v = await graph.read(validation);
        const patch = { state: toState };
        if (conclusion) patch.conclusion = conclusion;
        else if (toState === 'EligibleForPortfolioReview') patch.conclusion = 'eligible';
        else if (toState === 'Rejected') patch.conclusion = 'rejected';
        else if (toState === 'NeedsEvidence') patch.conclusion = 'needs_evidence';
        await graph.update(validation, v.revision, patch);
      });
      return validation;
    },

    async AdvanceAllocationProposal({ proposal, toState }, context) {
      await context.edit(async (graph) => {
        const p = await graph.read(proposal);
        await graph.update(proposal, p.revision, { state: toState });
      });
      return proposal;
    },

    async RecordExecutionReceipt(input, context) {
      assertGovernanceKey('ExecutionReceipt', input.receiptId);
      const ref = { type: 'ExecutionReceipt', id: input.receiptId };
      await context.edit(async (graph) => {
        const existing = await tryRead(graph, ref);
        if (!existing) {
          await graph.create(ref, { ...input });
        }
      });
      return ref;
    },

    async ApproveDeployment({ deployment, approval }, context) {
      await context.edit(async (graph) => {
        const dep = await graph.read(deployment);
        const app = await graph.read(approval);
        await graph.update(deployment, dep.revision, {
          approvalRef: approval.id,
          riskAssessmentRef: app.properties.assessmentRef,
          state: 'Authorized',
        });
        await graph.link({ type: 'StrategyDeploymentApproval', from: deployment, to: approval });
      });
      return deployment;
    },

    async TransitionStrategyDeployment({ deployment, toState, receipt, externalDeploymentId }, context) {
      await context.edit(async (graph) => {
        const dep = await graph.read(deployment);
        const patch = { state: toState };
        if (toState === 'Activating') patch.desiredState = 'active';
        if (toState === 'SuspensionRequested') patch.desiredState = 'suspended';
        if (toState === 'RetirementRequested') patch.desiredState = 'retired';
        if (toState === 'Active') {
          patch.observedState = 'active';
          patch.observedAt = new Date().toISOString();
        } else if (toState === 'Suspended') {
          patch.observedState = 'suspended';
          patch.observedAt = new Date().toISOString();
        } else if (toState === 'Retired') {
          patch.observedState = 'retired';
          patch.observedAt = new Date().toISOString();
        } else if (toState === 'Unknown' || toState === 'ActivationFailed') {
          patch.observedState = 'unknown';
          patch.observedAt = new Date().toISOString();
        }
        if (externalDeploymentId) patch.externalDeploymentId = externalDeploymentId;
        if (receipt) {
          await graph.read(receipt);
          patch.lastReceiptRef = receipt.id;
        }
        if (toState === 'AwaitingPortfolioRisk' && dep.properties.state === 'Suspended') {
          patch.desiredState = 'active';
          if (context.principal?.owner) patch.requestedBy = context.principal.owner;
        }
        await graph.update(deployment, dep.revision, patch);
        if (receipt) {
          const existingLinks = await graph.follow(deployment, 'lastReceipt');
          if (!existingLinks.some((item) => item.ref.id === receipt.id)) {
            await graph.link({ type: 'StrategyDeploymentLastReceipt', from: deployment, to: receipt });
          }
        }
      });
      return deployment;
    },

    async AdvanceRiskIncident({ incident, toState }, context) {
      await context.edit(async (graph) => {
        const cur = await graph.read(incident);
        await graph.update(incident, cur.revision, { state: toState });
      });
      return incident;
    },

    async AdvanceReconciliationCase({ reconciliationCase, toState }, context) {
      await context.edit(async (graph) => {
        const cur = await graph.read(reconciliationCase);
        await graph.update(reconciliationCase, cur.revision, { state: toState });
      });
      return reconciliationCase;
    },

    async ConfirmTradingDecisionOutcome({ decision, revision, observation, assessment, lesson, appliesWhen }, context) {
      const reviewer = context.principal?.owner ?? 'independent-evaluator';
      await context.edit(async (graph) => {
        const d = await graph.read(decision);
        const o = await graph.read(observation);
        const obsRev = o.revision ?? 1;
        // Deterministic observation digest computed from canonical JSON without node:crypto import
        const obsPayload = JSON.stringify({ id: o.ref.id, revision: obsRev, observedAt: o.properties.observedAt, metrics: o.properties.metrics ?? {} });
        let h1 = 0x811c9dc5;
        let h2 = 0x9e3779b9;
        for (let i = 0; i < obsPayload.length; i += 1) {
          const c = obsPayload.charCodeAt(i);
          h1 = Math.imul(h1 ^ c, 0x01000193) >>> 0;
          h2 = Math.imul(h2 ^ (c + i), 0x85ebca6b) >>> 0;
        }
        const obsDigest = (h1.toString(16).padStart(8, '0') + h2.toString(16).padStart(8, '0')).repeat(4);

        await graph.update(decision, revision, {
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
      return decision;
    },
  };
}
