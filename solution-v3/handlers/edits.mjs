// MondayV3 atomic governance edit Functions.
// Follows exact @mdn-foundry/engine edit staging contract:
//   return context.edit(resultRef, async (graph) => { ... graph.create / graph.edit / graph.link ... });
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
  Position: { prop: 'positionRef', link: 'OperationalReviewPosition' },
  Balance: { prop: 'balanceRef', link: 'OperationalReviewBalance' },
  PortfolioSnapshot: { prop: 'portfolioSnapshotRef', link: 'OperationalReviewPortfolioSnapshot' },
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
        const existingLinks = await graph.follow(deployment, 'lastReceipt');
        if (!existingLinks.some((item) => item.ref.id === receipt.id)) {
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
              }
            }
          }
        }
      });
    },

    OpenOperationalReview({ reviewId, target, reason, recommendations }, context) {
      assertGovernanceKey('OperationalReview', reviewId);
      const binding = REVIEWABLE_TARGET_LINK[target.type];
      if (!binding) throw new Error(`Type ${target.type} does not implement Reviewable`);
      const actor = context.principal?.owner ?? 'monday-automate';
      const reviewRef = { type: 'OperationalReview', id: reviewId };

      return context.edit(reviewRef, async (graph) => {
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
