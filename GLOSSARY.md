# Glossary

The language of Monday's Ontology. One term, one meaning. Monday itself owns the
hot path, risk, signing, holdout enforcement, the campaign seam and the DuckDB
ledger; this language describes relations between things, not how they run.

## Research

**Market** — A venue and product line whose data is looked at together, such as
`binance-usdm`.

**Market Day** — One Market on one UTC calendar day. The smallest piece of data
that can be looked at or held back. Market Days never overlap.

**Market Month** — A Market's days in one UTC calendar month. Looks and claims meet
here.

**Study** — One bounded research question whose outcome is written down.

**Exposure** — The fact that a Study looked at outcomes (returns, labels, or
anything derived from them) on a range of Market Days. Reading prices to build
features is not an Exposure; reading what happened next is.

**Role** (of an Exposure) — How the outcomes were used: `development`,
`walk_forward_oos`, `out_of_sample`, `holdout_scored`, or `diagnostic`. A Role
describes what was done, never whether a claim about it was valid.

An Exposure is declared before looking, so it can be refused. A look that already
happened is a fact: it is recorded and never refused.

**Untouched** — A Market Day with no Exposure by any Study.

**Holdout Claim** — A Study's statement that the Market Days it is about to score
are Untouched. An accepted claim reserves those days.

**Reserved** — A Market Day held by one Study's accepted Holdout Claim.

**Scored** — A claim whose own Study has scored all of its days, once.

**Disputed** — A claim that was false when it was made: a Study, perhaps its own,
had already looked at some of its days.

**Broken** — A claim that was true when it was made and did not last: some of its
days were looked at before it was scored whole.

**Withdrawn** — A claim released before any of its days were looked at.

**Hypothesis** — A statement about the market that a Study tests.

**Finding** — A result a Study reports about a Hypothesis. Every Finding comes
from one recorded Exposure.

**Cost Model** — The fees, slippage and funding a Finding was measured under.

**Dataset** — A frozen, content-addressed input.

**Evidence** — A content-addressed artifact that backs a Study.

## Clouds

**Cloud Account** — One account or project at a cloud provider.

**Reading** — Everything one Cloud Account held at one instant. A Reading is whole or
it is not made.

**Host** — A machine in a Cloud Account. A Host that is `running`, `stopped` or
`changing` exists.

**Deleted** — A Host that someone is on record as deleting.

**Missing** — A Host that the cloud no longer lists, and that nobody is on record as
deleting.

**Open Port** — Traffic that a rule of the cloud lets in to some Hosts. It says what
is let in, not whether anything answers.

**Storage** — A bucket or a disk in a Cloud Account.

**Outlives its Host** — A disk that is kept when its Host is deleted.

## Access

**Marking** — A label a reader must hold to see an object. A result derived from a
marked object keeps the marking.

**Fold validation** (`FOLD_VALIDATION`) — Outcomes shared with later model
selection. Never shown to whoever generates candidates.

**Sealed holdout** (`SEALED_HOLDOUT`) — Outcomes of a scored holdout.
