"""Read one pinned P3 negative run and its matrices. Emit diagnostics and an inert plan."""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import math
import re
from pathlib import Path

import numpy as np

from run_p3_r28_factor_factory import (
    compute_canonical_factor_definition_digest,
    compute_factor_version_immutability_digest,
    compute_ndarray_digest,
    load_and_verify_frozen_rules,
    parse_utc_iso_to_ms,
    sha256_hex_json,
    validate_available_at_split_isolation,
)


def require(condition, label):
    if not condition:
        raise ValueError(f"Invalid P3 evidence: {label}")


def validate_run(proof, summary, rules):
    require(proof["schema"] == "monday.v3.p3_r28_automated_factor_factory_proof.v1"
            and proof["isSyntheticContractFixture"] is False
            and proof["proofCategory"] == "real_source_isolated_nonsealed_local_cpu_factor_factory"
            and summary["schema"] == "monday.v3.p3_r28_factor_factory_run_output.v1", "source category")
    frozen = proof["frozenEvaluationRules"]
    require(frozen["autoPromotionAllowed"] is False
            and frozen["frozenRulesDigest"] == summary["frozenRulesDigest"] == rules["frozenRulesDigest"],
            "frozen rules")
    primary = proof["primaryFactoryRun"]
    require(all(primary[k] == summary[k] for k in (
        "factoryRunId", "studyId", "trainSplitId", "innerDevSplitId", "stopReason", "budget",
        "funnelCounts", "multipleTestingLedger", "compactCandidateLedger", "evaluatedCandidatesDetail",
    )) and summary["stopReason"] == "completed_queue", "primary run binding")
    code = proof["codeProvenance"]
    require(code == summary["codeProvenance"] and code["codeProvenanceStatus"] == "verified"
            and code["gitDirty"] is False and code["sourceDirty"] is False
            and code["codeDigest"] == code["verifiedCommitBlobSha256"], "code provenance")

    ds = rules["datasetContract"]
    src = proof["authorizedRealDataSource"]
    require(all(src[k] is False for k in (
        "sealedHoldoutTouched", "monolithic183dArchiveTouched", "supersededPrefixTouched",
    )), "protected input")
    ts = parse_utc_iso_to_ms(ds["maxOpenUtc"]) + np.arange(1 - ds["nhour"], 1) * ds["barDurationMs"]
    split = validate_available_at_split_isolation(ts)
    require(split == summary["timeSplit"], "PIT split")
    window = {
        "nhour": ds["nhour"], "availableAtExceedingCutoffCount": 0,
        "startUtc": split["shardGrid"]["openUtc"][0], "endUtc": ds["maxOpenUtc"],
        "startAvailableAtUtc": split["shardGrid"]["availableAtUtc"][0],
        "endAvailableAtUtc": ds["maxAvailableAtUtc"],
    }
    shard = {"npzSha256": ds["authorizedShardSha256"], "npzByteSize": ds["authorizedShardByteSize"],
             "gcsNpzUri": ds["authorizedShardGcsUri"], "window": window}
    require(summary["inputShard"] == dict(shard, allowSyntheticTestShard=False)
            and all(src[k] == v for k, v in shard.items()), "shard")

    readback = proof["isolatedDockerMondayV3Readback"]
    ids = readback["registeredObjectIds"]
    require(readback["ontology"] == "MondayV3" and readback["liveControlPlaneMutated"] is False
            and readback["teardownCompleted"] is True
            and ids["primaryFactoryRunId"] == summary["factoryRunId"]
            and ids["tightBudgetFactoryRunId"] == proof["tightBudgetExhaustionRun"]["factoryRunId"]
            and all(ids[k] == summary[k] for k in ("studyId", "trainSplitId", "innerDevSplitId")),
            "run identities")
    queue = readback["nextStepResearchQueueConsumerOutput"]
    require(queue["schema"] == "monday.v3.p3_next_step_research_consumer.v1"
            and all(queue[k] == summary[k] == ds[k] for k in ("datasetFamily", "factorFamily")),
            "queue identity")
    gate = queue["productionExecutionGate"]
    require(queue["independentEvaluatorReviewQueue"] == [] and gate["approvedForProductionExecution"] == []
            and gate["zeroUnvalidatedFactorsAdmittedToProduction"] is True, "promotion gate")
    return readback, queue["researchAgentNextPlanningInput"]


def validate_plan(proof, summary, rules, readback, plan):
    if plan.get("reason"):
        raise ValueError(f"No research plan: {plan['reason']}")
    trial = summary["multipleTestingLedger"]
    tight = proof["tightBudgetExhaustionRun"]
    status = readback["finalMultiRunFactoryStatusSummary"]
    n = len(summary["evaluatedCandidatesDetail"])
    floor = plan["nextRunPriorCumulativeTrialsFloor"]
    require(n > 0 and n == trial["newEvaluatedTrials"] == summary["funnelCounts"]["falsifiedRetainedCount"]
            and trial["failedEvaluationsIncludedInDenominator"] is True
            and trial["priorCumulativeTrials"] == rules["cumulativeMultipleTestingGates"]["priorHistoricalTrialsFloor"]
            and trial["priorCumulativeTrials"] + n == trial["cumulativeTrialsDenominator"] == tight["priorCumulativeTrials"]
            and tight["stopReason"] == "budget_exhausted"
            and tight["newEvaluatedTrials"] == tight["funnelCounts"]["innerDevEvaluatedCount"] == 1
            and tight["priorCumulativeTrials"] + 1 == tight["cumulativeTrialsDenominator"] == floor
            and status["latestCumulativeTrialsDenominator"] == floor and status["factoryRunCount"] == 2
            and status["denominatorMonotonicityVerified"] is True
            and plan["denominatorMonotonicityVerified"] is True, "trial floor")
    ledger = summary["compactCandidateLedger"]
    blocked = sorted({c["canonicalDefinitionDigest"] for c in ledger})
    require(len(ledger) == summary["funnelCounts"]["generatedCount"]
            and all(c["autoPromoted"] is False for c in ledger)
            and len(blocked) == plan["blockedCanonicalDefinitionDigestCount"]
            and blocked == sorted(plan["blockedCanonicalDefinitionDigests"])
            and all(re.fullmatch("[0-9a-f]{64}", d) for d in blocked), "duplicate blocklist")
    require(plan["recommendedHypothesisAxis"] == "calibration"
            and plan["recommendedAllocationMode"] == "unguided_control"
            and readback["registeredObjectIds"]["learningDirectiveId"] in plan["recalledRequiredDirectives"],
            "unsupported plan")
    return {
        "sourceRecommendedAxis": plan["recommendedHypothesisAxis"], "mode": plan["recommendedAllocationMode"],
        "priorCumulativeTrials": floor, "blockedCanonicalDefinitionDigests": blocked,
        "requiredDirectives": plan["recalledRequiredDirectives"],
        "control": "Use unchanged scores on the same train and inner_dev windows under equal budgets.",
        "candidateDefinitionsToRetry": [
            c["canonicalSlug"] for c in ledger if c["canonicalDefinitionDigest"] not in blocked
        ],
    }


def propose_followup(diagnostics):
    # These are historical cost sensitivities at fixed gross returns, not trading thresholds.
    cost_cases = []
    new_signal = []
    for result in diagnostics:
        version = result["factorVersionId"]
        if result["failure"] == "costs_erased_gross":
            cost_cases.append({
                "factorVersionId": version,
                "breakEvenTotalCostBps": result["grossBps"],
                "breakEvenCostReductionBps": abs(result["netBps"]),
            })
        else:
            new_signal.append(version)
    return {
        "nextStep": "diagnose_calibration" if cost_cases else "require_new_signal",
        "hypothesis": (
            "Check whether score calibration could reduce total costs to the break-even level at unchanged gross returns."
            if cost_cases else
            "Require a new signal hypothesis before calibration. No version had positive gross returns."
        ),
        "costThresholdDiagnostics": cost_cases,
        "excludedFromCostOnlyRetry": new_signal,
        "requiresNewSignalHypothesis": new_signal,
    }


def immutable_digest(row, summary):
    code = summary["codeProvenance"]
    return compute_factor_version_immutability_digest(
        factor_ref=row["factorId"], expression_kind=row["expressionKind"], expression_ast=row["expressionAst"],
        transform_config=row["transformConfig"], horizon_mapping=row["horizonMapping"],
        dataset_family=summary["datasetFamily"], split_ref=summary["innerDevSplitId"],
        code_repo=code["codeRepo"], code_commit_sha=code["codeCommitSha"], code_path=code["codePath"],
        code_digest=code["codeDigest"], params_digest=row["paramsDigest"],
        feature_matrix_ref=row["featureMatrixRef"], feature_matrix_digest=row["featureMatrixDigest"],
    )


def diagnose(row, summary, rules, directory):
    slug = row["canonicalSlug"]
    require(re.fullmatch(r"r28_p3_[a-z0-9_]+", slug), "slug")
    name = f"{slug}_cs_ts_z.npz"
    run = summary["factoryRunId"].split(":")[-1]
    require(row["factorId"] == f"gov:factor:{summary['factorFamily']}:{slug}"
            and row["factorVersionId"] == f"gov:factor-version:{slug}:1.0.0-{run}"
            and row["featureMatrixRef"] == f"foundry://artifacts/r28/p3/{run}/{name}", "matrix identity")
    ds = rules["datasetContract"]
    transform = row["transformConfig"]
    require(transform["sourceShardSha256"] == ds["authorizedShardSha256"]
            and transform["sourceShardMaxAvailableAtUtc"] == ds["maxAvailableAtUtc"]
            and transform["sourceShardMaxOpenUtc"] == ds["maxOpenUtc"]
            and row["canonicalDefinitionDigest"] == compute_canonical_factor_definition_digest(
                family=summary["factorFamily"], factor_category=row["factorCategory"],
                definition_spec=row["definitionSpec"])
            and row["paramsDigest"] == sha256_hex_json({
                "transformConfig": transform, "horizonMapping": row["horizonMapping"]})
            and row["immutabilityDigest"] == immutable_digest(row, summary), "factor digests")
    path = directory / name
    require(path.is_file() and not path.is_symlink(), "matrix file")
    raw = path.read_bytes()
    require(hashlib.sha256(raw).hexdigest() == row["featureMatrixDigest"], "matrix bytes")
    with np.load(io.BytesIO(raw), allow_pickle=False) as archive:
        require(archive.files == ["cs_ts_z"], "matrix columns")
        matrix = archive["cs_ts_z"]
    require(matrix.dtype == np.float32 and matrix.shape == (ds["symbolCount"], ds["nhour"], 2)
            and compute_ndarray_digest(matrix)["sha256"] == transform["tensorDigestFloat32"], "matrix tensor")
    dev = rules["splitSpec"]["innerDev"]
    cs = matrix[:, dev["decisionLo"]:dev["decisionHiExclusive"], 0].astype(np.float64)
    require(np.isfinite(cs).all(), "nonfinite inner_dev signal")
    bt = row["innerDevBacktestPreAllCosts"]
    gross, net = bt["grossReturnBps"], bt["netReturnBps"]
    costs = bt["venueFeeBps"] + bt["slippageBps"]
    require(bt["grossAccountingBasis"] == "pre_all_costs" and costs >= 0 and net <= 0
            and math.isclose(gross - costs, net, abs_tol=0.11), "cost attribution")
    return {
        "factorVersionId": row["factorVersionId"], "matrixSha256": row["featureMatrixDigest"],
        "innerDevMeanAbsHourlyCsZChange": float(np.mean(np.abs(np.diff(cs, axis=1)))),
        "grossBps": gross, "netBps": net, "costBps": round(costs, 2),
        "failure": "nonpositive_gross" if gross <= 0 else "costs_erased_gross",
    }


def consume(proof_path, proof_sha256, summary_path, matrix_dir):
    raw = proof_path.read_bytes()
    require(hashlib.sha256(raw).hexdigest() == proof_sha256, "proof digest")
    proof = json.loads(raw)
    summary_bytes = summary_path.read_bytes()
    summary = json.loads(summary_bytes)
    rules = load_and_verify_frozen_rules()
    readback, plan = validate_run(proof, summary, rules)
    next_plan = validate_plan(proof, summary, rules, readback, plan)
    rows = summary["evaluatedCandidatesDetail"]
    ids = readback["registeredObjectIds"]
    versions = {r["factorVersionId"] for r in rows}
    require(len(versions) == len(rows) == plan["retainedFailureLessonCount"]
            and versions == set(ids["factorVersionIds"]), "version set")

    def by_version(records):
        require(len(records) == len(versions) and {r["factorVersionId"] for r in records} == versions,
                "incomplete version join")
        return {r["factorVersionId"]: r for r in records}

    ledger = by_version([c for c in summary["compactCandidateLedger"] if c["innerDevEvaluated"]])
    lessons = by_version(plan["retainedFailureLessons"])
    reviews = by_version(readback["recordedAdmissionReviews"])
    # Match factoryReportId in the P3 driver. Hash the raw UTF-8 version ID.
    report_ids = {
        key: f"src:eval:p3-{hashlib.sha256(key.encode('utf-8')).hexdigest()}-inner-dev"
        for key in versions
    }
    require(sorted(ids["evaluationReportIds"]) == sorted(report_ids.values())
            and all(reviews[key]["reportId"] == report_ids[key] for key in versions),
            "version report binding")
    results = []
    for row in rows:
        key = row["factorVersionId"]
        entry, lesson, review = ledger[key], lessons[key], reviews[key]
        require(row["outcome"] == review["outcome"] == "falsified_retained"
                and row["innerDevEvaluated"] is True
                and row["eliminationStage"] == "inner_dev_full_cost_gate"
                and all(row[k] == entry[k] for k in (
                    "candidateId", "factorId", "canonicalSlug", "canonicalDefinitionDigest",
                    "immutabilityDigest", "outcome", "eliminationReason", "eliminationStage"))
                and all(row[k] == review[k] == lesson[k] for k in (
                    "factorId", "canonicalSlug", "eliminationStage"))
                and lesson["failureRationale"] == review["eliminationReason"] == row["eliminationReason"]
                and lesson["failureDirectiveRef"] == ids["learningDirectiveId"]
                and entry["netReturnBps6bp"] == row["innerDevBacktestPreAllCosts"]["netReturnBps"],
                "negative evidence")
        results.append(diagnose(row, summary, rules, matrix_dir))
    next_plan.update(propose_followup(results))
    return {
        "proofSha256": proof_sha256, "summarySha256": hashlib.sha256(summary_bytes).hexdigest(),
        "factoryRunId": summary["factoryRunId"], "nextExperimentProposal": next_plan,
        "innerDevAttribution": results, "matricesReused": len(results),
        "newTrials": 0, "fits": 0, "promotions": 0,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proof", type=Path, required=True)
    parser.add_argument("--proof-sha256", required=True, help="Digest from the trusted P3 producer")
    parser.add_argument("--summary", type=Path, required=True)
    parser.add_argument("--matrix-dir", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = consume(args.proof, args.proof_sha256, args.summary, args.matrix_dir)
        print(json.dumps(result, allow_nan=False, indent=2))
    except (ValueError, KeyError, TypeError, OSError) as exc:
        parser.error(str(exc))
