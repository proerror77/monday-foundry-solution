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

## Trading

**Trading System** — Everything one owner trades with.

**Asset Class** — A kind of thing the Trading System trades, such as Crypto.

**Venue** — An exchange or a chain where Asset Classes are traded. A Market is
narrower: one Venue and one product line, whose data is looked at together.

**Instrument** — One thing that can be traded on a Venue, such as the BTCUSDT
perpetual.

**Trading Account** — An account or a wallet that can hold Positions on a Venue.
Real money and test money are never added together.

**Position** — What a Trading Account holds of one Instrument, on one side.
_Avoid_: exposure. Here an Exposure is a Study's look at outcomes.

**Strategy** — A way of deciding what to hold.

**Strategy Run** — One Strategy, run by one Host, on one Trading Account. A
Position comes from a Strategy Run.

**Host** — A machine that Strategy Runs run on.

**Heartbeat** — The last instant a Strategy Run or a Host said it was alive.

**Watched** — A Position whose Strategy Run is alive, on a Host that is alive. A
paused run still watches what it holds.

**Unattended** — A Position whose Strategy Run is not alive.

**Unexplained** — A Position that comes from no Strategy Run on record, or is held
by no Trading Account on record.

**Unread** — A Trading Account that could not be read lately. Any total that
includes it is only a minimum.

**Table** — The rows of one kind of object, as their owner holds them. Facts about
the Trading System come only from tables.

**Key** — A column in which one row names another. A key is what a relation is.

**Dangling** — A key that names nothing on record. The fact is kept, and said.

**Table Reading** — When one Table was last read. A load claims the Table first, so
a delayed load is refused before it changes anything. The Table counts as read when
that load is closed, and from then on has as many rows as that load had.

## Access

**Marking** — A label a reader must hold to see an object. A result derived from a
marked object keeps the marking.

**Fold validation** (`FOLD_VALIDATION`) — Outcomes shared with later model
selection. Never shown to whoever generates candidates.

**Sealed holdout** (`SEALED_HOLDOUT`) — Outcomes of a scored holdout.
