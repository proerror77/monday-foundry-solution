# Funding shadow review

The funding controller joins a completed screening run and a successful scorer invocation for the same directed path and evidence digest.
It runs after the published graph under the existing controller and funding slot locks.
The Scenario description records both IDs. The graph's cognitive proposal fields stay empty.

A positive baseline with nonpositive stress can propose one shadow exclusion per scan.
The scorer supplies both values. Keep, halve, switch and skip show indicative 24-hour effects at fixed unit costs.
Switch identifies an alternative to review. It never reallocates capital or writes to the alternative.

1. Read the original invocation, validate its endpoint and input digest, and check the active shadow mandate.
2. Call `ValidateFundingArbTriage` on the current Opportunity.
3. Stage `RecordOpportunityTriage` in one persisted Scenario. Require one object, no links and only the exclusion edits.
4. Call the same Function inside the Scenario. Require `shadow_candidate` on main and `reject_cost_exceeds_edge` in the Scenario.
5. Submit the revision to the configured independent reviewer. Replays reuse the same IDs. Timer scans never merge.
6. After approval, use the original controller with `--resume-approved <scenario-id>` under both locks.
   The controller reads the saved workflow receipts and current slots before any drain, score or workflow submission.
   It refuses changed evidence, an expired snapshot, a different reviewer, a conflict or an unapproved revision.
7. Apply `ApplyOpportunityTriageScenario` and check the merged Scenario, Opportunity and downstream Function.
   The Opportunity stays non-executable. The source owns the next slot refresh.

## Host integration

Apply `research-pipeline/paper_engine/funding-autonomous-loop.patch` with zero fuzz to the deployed controller.
The input SHA-256 is `a59a2f850a9cacf3dd5acd6c4b2ed111d01ea507676b66bc7e9e60c8df6f818c`.
Install `funding-shadow-replan.mjs` and a site-local `funding-shadow-reviewer` containing the existing reviewer owner ID alongside it.
Verify the scorer, identity helper and release before replacing the controller atomically. Keep its prior bytes for rollback.

Run an approved review promptly as the controller account. The sample expires after 420 seconds or on slot rotation, whichever occurs first.

```sh
flock -w 90 /var/lib/monday-foundry/autonomous.lock \
  flock -w 180 /var/lib/monday-foundry/funding-slots.lock \
  node /opt/monday-foundry/sync/funding-autonomous-loop.mjs --resume-approved "$scenario_id"
```

An expired decision needs a fresh scan and review. Never apply it to the next occupant of a slot.
Restore the previous controller under both locks to roll back. Retain the review and prediction history.
