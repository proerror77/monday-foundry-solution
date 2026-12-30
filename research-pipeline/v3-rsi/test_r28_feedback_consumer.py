"""Offline contract tests. All inputs are synthetic and scoped to a temporary directory."""
import copy
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import numpy as np

import r28_feedback_consumer as feedback


class FeedbackTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        rules = feedback.load_and_verify_frozen_rules()
        ds = rules["datasetContract"]
        ts = feedback.parse_utc_iso_to_ms(ds["maxOpenUtc"]) + np.arange(1 - ds["nhour"], 1) * ds["barDurationMs"]
        split = feedback.validate_available_at_split_isolation(ts)
        shard = dict(
            gcsNpzUri=ds["authorizedShardGcsUri"], npzSha256=ds["authorizedShardSha256"],
            npzByteSize=ds["authorizedShardByteSize"],
            window=dict(nhour=ds["nhour"], availableAtExceedingCutoffCount=0,
                        startUtc=split["shardGrid"]["openUtc"][0], endUtc=ds["maxOpenUtc"],
                        startAvailableAtUtc=split["shardGrid"]["availableAtUtc"][0],
                        endAvailableAtUtc=ds["maxAvailableAtUtc"]),
        )
        code = dict(codeDigest="a" * 64, verifiedCommitBlobSha256="a" * 64, codeCommitSha="b" * 40,
                    codeRepo="test", codePath="test.py", codeProvenanceStatus="verified",
                    gitDirty=False, sourceDirty=False)
        run = "test:synthetic"
        scope = dict(studyId="test-study", trainSplitId="test-train", innerDevSplitId="test-inner")
        family = dict(datasetFamily=ds["datasetFamily"], factorFamily=ds["factorFamily"])
        self.primary = dict(
            **scope, factoryRunId=run, stopReason="completed_queue", budget=rules["resourceAndSearchBudgets"],
            funnelCounts=dict(generatedCount=5, falsifiedRetainedCount=5),
            multipleTestingLedger=dict(priorCumulativeTrials=32, newEvaluatedTrials=5,
                                       cumulativeTrialsDenominator=37, failedEvaluationsIncludedInDenominator=True),
            evaluatedCandidatesDetail=[], compactCandidateLedger=[],
        )
        self.summary = dict(
            self.primary, schema="monday.v3.p3_r28_factor_factory_run_output.v1",
            codeProvenance=code, **family, frozenRulesDigest=rules["frozenRulesDigest"],
            inputShard=dict(shard, allowSyntheticTestShard=False), timeSplit=split,
        )
        ids = dict(**scope, primaryFactoryRunId=run, tightBudgetFactoryRunId="tight",
                   factorVersionIds=[], evaluationReportIds=[], learningDirectiveId="test-directive")
        self.plan = dict(
            nextRunPriorCumulativeTrialsFloor=38, denominatorMonotonicityVerified=True,
            recommendedHypothesisAxis="calibration", recommendedAllocationMode="unguided_control",
            blockedCanonicalDefinitionDigests=[], blockedCanonicalDefinitionDigestCount=5,
            recalledRequiredDirectives=["test-directive"], retainedFailureLessons=[], retainedFailureLessonCount=5,
        )
        self.readback = dict(
            ontology="MondayV3", liveControlPlaneMutated=False, teardownCompleted=True,
            registeredObjectIds=ids, recordedAdmissionReviews=[],
            finalMultiRunFactoryStatusSummary=dict(latestCumulativeTrialsDenominator=38, factoryRunCount=2,
                                                   denominatorMonotonicityVerified=True),
            nextStepResearchQueueConsumerOutput=dict(
                **family, schema="monday.v3.p3_next_step_research_consumer.v1",
                independentEvaluatorReviewQueue=[], researchAgentNextPlanningInput=self.plan,
                productionExecutionGate=dict(approvedForProductionExecution=[],
                                             zeroUnvalidatedFactorsAdmittedToProduction=True)),
        )
        # Exercise the production parser with a local test double. Never publish these records.
        self.proof = dict(
            schema="monday.v3.p3_r28_automated_factor_factory_proof.v1", isSyntheticContractFixture=False,
            proofCategory="real_source_isolated_nonsealed_local_cpu_factor_factory",
            frozenEvaluationRules=dict(autoPromotionAllowed=False, frozenRulesDigest=rules["frozenRulesDigest"]),
            codeProvenance=code, primaryFactoryRun=self.primary, isolatedDockerMondayV3Readback=self.readback,
            authorizedRealDataSource=dict(shard, sealedHoldoutTouched=False, monolithic183dArchiveTouched=False,
                                          supersededPrefixTouched=False),
            tightBudgetExhaustionRun=dict(factoryRunId="tight", stopReason="budget_exhausted",
                                          priorCumulativeTrials=37, newEvaluatedTrials=1,
                                          cumulativeTrialsDenominator=38, funnelCounts=dict(innerDevEvaluatedCount=1)),
        )
        for i in range(5):
            slug = f"r28_p3_test_{i}"
            key = f"gov:factor-version:{slug}:1.0.0-synthetic"
            report = f"src:eval:p3-{hashlib.sha256(key.encode()).hexdigest()}-inner-dev"
            ids["factorVersionIds"].append(key)
            ids["evaluationReportIds"].append(report)
            identity = dict(canonicalSlug=slug, factorId=f"gov:factor:{ds['factorFamily']}:{slug}",
                            factorVersionId=key, eliminationStage="inner_dev_full_cost_gate")
            self.readback["recordedAdmissionReviews"].append(dict(
                identity, reportId=report, outcome="falsified_retained", eliminationReason="cost"))
            self.plan["retainedFailureLessons"].append(dict(
                identity, failureRationale="cost", failureDirectiveRef="test-directive"))
            definition = {"index": i}
            digest = feedback.compute_canonical_factor_definition_digest(
                family=ds["factorFamily"], factor_category="test", definition_spec=definition)
            self.plan["blockedCanonicalDefinitionDigests"].append(digest)
            entry = dict(identity, innerDevEvaluated=True, candidateId=str(i), outcome="falsified_retained",
                         eliminationReason="cost", autoPromoted=False, canonicalDefinitionDigest=digest,
                         netReturnBps6bp=i - 6)
            self.primary["compactCandidateLedger"].append(entry)
            row = dict(
                entry, featureMatrixRef=f"foundry://artifacts/r28/p3/synthetic/{slug}_cs_ts_z.npz",
                transformConfig=dict(sourceShardSha256=shard["npzSha256"], sourceShardMaxOpenUtc=ds["maxOpenUtc"],
                                     sourceShardMaxAvailableAtUtc=ds["maxAvailableAtUtc"]),
                horizonMapping={}, factorCategory="test", definitionSpec=definition,
                expressionKind="python_panel_transform", expressionAst=None,
                innerDevBacktestPreAllCosts=dict(grossReturnBps=i, netReturnBps=i - 6, venueFeeBps=4,
                                                 slippageBps=2, grossAccountingBasis="pre_all_costs"),
            )
            self.primary["evaluatedCandidatesDetail"].append(row)
            matrix = np.zeros((36, 2184, 2), dtype=np.float32)
            matrix[:, 1464:2160:2, 0] = i / 2
            path = self.root / Path(row["featureMatrixRef"]).name
            np.savez_compressed(path, cs_ts_z=matrix)
            row["featureMatrixDigest"] = hashlib.sha256(path.read_bytes()).hexdigest()
            row["transformConfig"]["tensorDigestFloat32"] = feedback.compute_ndarray_digest(matrix)["sha256"]
            row["paramsDigest"] = feedback.sha256_hex_json({
                "transformConfig": row["transformConfig"], "horizonMapping": row["horizonMapping"]})
            row["immutabilityDigest"] = feedback.immutable_digest(row, self.summary)
            entry["immutabilityDigest"] = row["immutabilityDigest"]
        self.summary = copy.deepcopy(self.summary)

    def consume(self, pin=None):
        proof_path = self.root / "proof.json"
        summary_path = self.root / "summary.json"
        proof_path.write_text(json.dumps(self.proof))
        summary_path.write_text(json.dumps(self.summary))
        digest = pin or hashlib.sha256(proof_path.read_bytes()).hexdigest()
        return feedback.consume(proof_path, digest, summary_path, self.root)

    def test_abstention_stops_planning(self):
        self.plan.update(recommendedHypothesisAxis=None, recommendedAllocationMode=None, reason="no_scored_feedback")
        with self.assertRaisesRegex(ValueError, "No research plan: no_scored_feedback"):
            self.consume()

    def test_reuses_matrices_and_keeps_failures_out(self):
        out = self.consume()
        self.assertEqual([r["innerDevMeanAbsHourlyCsZChange"] for r in out["innerDevAttribution"]],
                         [0, 0.5, 1, 1.5, 2])
        self.assertEqual(out["innerDevAttribution"][1]["failure"], "costs_erased_gross")
        self.assertEqual(out["innerDevAttribution"][0]["failure"], "nonpositive_gross")
        self.assertEqual(out["newTrials"], 0)
        plan = out["nextExperimentProposal"]
        self.assertEqual(plan["priorCumulativeTrials"], 38)
        self.assertEqual(len(plan["blockedCanonicalDefinitionDigests"]), 5)
        self.assertEqual(plan["candidateDefinitionsToRetry"], [])

    def test_failure_mix_changes_proposal_without_retry_or_fit(self):
        mixed = self.consume()["nextExperimentProposal"]
        versions = self.readback["registeredObjectIds"]["factorVersionIds"]
        self.assertEqual(mixed["costThresholdDiagnostics"], [
            {"factorVersionId": versions[i], "breakEvenTotalCostBps": i, "breakEvenCostReductionBps": 6 - i}
            for i in range(1, 5)
        ])
        self.assertEqual(mixed["excludedFromCostOnlyRetry"], versions[:1])
        for run in (self.primary, self.summary):
            for i, row in enumerate(run["evaluatedCandidatesDetail"]):
                row["innerDevBacktestPreAllCosts"].update(grossReturnBps=-i, netReturnBps=-i - 6)
                run["compactCandidateLedger"][i]["netReturnBps6bp"] = -i - 6
        out = self.consume()
        negative = out["nextExperimentProposal"]
        self.assertEqual(mixed["nextStep"], "diagnose_calibration")
        self.assertEqual(negative["nextStep"], "require_new_signal")
        self.assertEqual(negative["sourceRecommendedAxis"], "calibration")
        self.assertNotEqual(mixed["hypothesis"], negative["hypothesis"])
        self.assertEqual(negative["costThresholdDiagnostics"], [])
        self.assertEqual(negative["requiresNewSignalHypothesis"], versions)
        self.assertEqual(negative["excludedFromCostOnlyRetry"], versions)
        self.assertEqual(negative["mode"], "unguided_control")
        self.assertEqual(negative["control"], mixed["control"])
        self.assertEqual(negative["candidateDefinitionsToRetry"], [])
        self.assertEqual([out[k] for k in ("newTrials", "fits", "promotions")], [0, 0, 0])

    def test_rejects_swapped_and_duplicate_reports(self):
        reports = self.readback["registeredObjectIds"]["evaluationReportIds"]
        # Vector generated by the P3 driver's sha256HexBoundary for version zero.
        self.assertEqual(reports[0], "src:eval:p3-145844fec1f90f920e803a4821a46cbbdf16b9840d8e020f9518f5d8ed52b008-inner-dev")
        first, second = self.readback["recordedAdmissionReviews"][:2]
        first["reportId"], second["reportId"] = reports[1], reports[0]
        with self.assertRaisesRegex(ValueError, "version report binding"):
            self.consume()
        first["reportId"] = reports[0]
        with self.assertRaisesRegex(ValueError, "version report binding"):
            self.consume()
        second["reportId"] = reports[1]
        reports.append(reports[0])
        with self.assertRaisesRegex(ValueError, "version report binding"):
            self.consume()

    def test_rejects_changed_proof_source_split_and_ledger(self):
        with self.assertRaisesRegex(ValueError, "proof digest"):
            self.consume("0" * 64)
        for obj, key, value in (
            (self.summary["inputShard"], "npzSha256", "0" * 64),
            (self.summary["timeSplit"], "purgeGapHours", 0),
            (self.summary, "frozenRulesDigest", "1" * 64),
            (self.summary, "factoryRunId", "unrelated"),
            (self.summary["compactCandidateLedger"][0], "autoPromoted", True),
            (self.plan, "nextRunPriorCumulativeTrialsFloor", 32),
            (self.plan, "blockedCanonicalDefinitionDigests", []),
            (self.plan, "recommendedAllocationMode", "guided"),
            (self.plan, "recommendedHypothesisAxis", "unknown"),
            (self.plan["retainedFailureLessons"][0], "factorVersionId", "unrelated"),
            (self.readback["recordedAdmissionReviews"][0], "outcome", "pending_independent_review"),
        ):
            with self.subTest(key=key), self.assertRaises(ValueError):
                old = obj[key]
                obj[key] = value
                try:
                    self.consume()
                finally:
                    obj[key] = old

    def test_rejects_unsafe_ref_or_changed_matrix(self):
        row = self.summary["evaluatedCandidatesDetail"][0]
        name = Path(row["featureMatrixRef"]).name
        path = self.root / name
        original = path.rename(self.root / "other.npz")
        path.symlink_to(original)
        with self.assertRaisesRegex(ValueError, "matrix file"):
            self.consume()
        path.unlink()
        path.write_bytes(b"bad")
        with self.assertRaisesRegex(ValueError, "matrix bytes"):
            self.consume()
        self.primary["evaluatedCandidatesDetail"][0]["featureMatrixRef"] = row["featureMatrixRef"] = "../other.npz"
        with self.assertRaisesRegex(ValueError, "matrix identity"):
            self.consume()
