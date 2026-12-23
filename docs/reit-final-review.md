# REIT review and production repair safeguards

## Code review

The review base is `a8e5fbacbf9556f404306cae12763f55cc6c4771`.
The only runtime diff is adding `REIT` to three source allowlists in
`holding_returns_materialize.sql`. The tests and README/documentation have no
runtime effect. No website, covariance pipeline, deployment automation, or
IBKR failure-handling code is changed.

The regression suite uses synthetic fixtures and an explicitly selected local
PostgreSQL database. CI currently runs lint/format checks; SQL integration tests
must be run separately with the documented test DSN.

This repository intentionally contains no production extracts, account records,
row-level inspection results, database snapshots, or operational credentials.
Detailed production-derived investigation notes are retained outside Git.

## Consumer inventory

Accessible organization code search and local development-source searches found:

| Consumer | Impact |
| --- | --- |
| `sf-web-api/app/services/covariance_matrix.py` | Latest account ticker preset gains eligible REITs. |
| `sf-web-api/app/services/holding.py` | Holding summaries, return/value/weight series, dividends and CSVs gain coverage. |
| `sf-web-api/app/services/all_holdings.py` | Holding summaries and holding-return CSVs gain coverage; the separate positions-based series is independent. |
| `sf-web-api/app/services/portfolio.py` | Reads the benchmark holding value for a summary component; preserve existing values in a weight-only repair. |
| `sf-web-api/app/services/factor_exposures.py` | Fund/aggregate weights, exposures and contribution breakdowns can change. |
| `sf-web-api/app/services/risk_forecast.py` | Weighted volatility, beta, active risk and contributions can change. |
| Development `sf-web-api/app/services/chatbot_holdings.py` | Dated ownership, holding lists and rankings gain REIT coverage. |
| Development `sf-web-api/app/services/chatbot_financial.py` | Received-dividend answers gain REIT coverage. |
| `sf-data-pipelines-airflow` | Daily/backfill/reload writers; schema and date integrity readers. |
| `sf-web-app` | Indirect consumers through the above APIs and chatbot views. |

No other direct reader was found in accessible indexed organization sources.
This does not certify unindexed/external applications or arbitrary SQL clients.
Some risk/exposure services use a global maximum date, while presets use each
account's maximum date; stale-account behavior remains unchanged.

## Backfill risks

An unrestricted upsert recomputes every selected holding, including columns
unrelated to REIT inclusion. Historical raw inputs and existing stored output
can disagree independently of this patch. Comparing new SQL only with old SQL
is insufficient: compare both with the frozen target before approving writes.

The primary key prevents duplicate keys, and the statement contains no DELETE.
Idempotency for unchanged input does not guarantee correctness of overwritten
history. Restoring the old SQL alone will not remove newly inserted REIT rows.

Source calendar coverage, finite returns and normalized weights are necessary
but not sufficient evidence of accounting completeness. Reconcile entry basis,
trade-only exits, distributions, corporate transactions and extreme returns
against retained source records. Do not assume older missing broker history can
be recovered through an API with limited retention.

## Narrow immediate-repair option

A selected account's latest complete date can be repaired independently of its
older REIT history. Calculate from at least the previous trading observation,
restrict all source CTEs to that account in an approved preview, and stage the
latest date's complete supported portfolio. Verify that the account's latest
REIT holdings are in the available covariance universe.

Insert missing REIT rows and update all affected existing closing weights.
Preserve other columns. Require no missing/invalid source observations, no
unreviewed non-weight changes, normalized weights, unique keys, and exact
before/after counts. Protect every other account and date. This can restore
current preset selection without certifying historic performance or dividends.
A longer current-holding-period repair needs the same safeguards and separate
review of any existing historical discrepancies.

## Deployment mechanism

The README describes a `prod` CodePipeline, while the checked-in GitHub workflow
triggers on `main`, uses the former repository name and does not pin a fetched
revision for deployment. Confirm the actual mechanism before any rollout.
Do not treat a merge as proof that the approved SQL reached the running service.

A development base can also differ from production in dependencies unrelated to
this fix. Prefer an approved SQL-only artifact or a separately approved
production patch containing only the three filter edits. When the DAG directory
is bind-mounted and the RDS helper opens SQL at invocation time, no image rebuild
is needed for this SQL-only change. Verify those conditions before relying on it.

Keep deployment-automation cleanup separate: choose an authoritative mechanism,
correct its branch/repository, pin approved artifacts and update documentation
in a dedicated change. Do not modify it as part of this fix.

## Approval-dependent execution and rollback plan

1. Approve an exact source window, account scope, artifact checksum and repair
   manifest. Resolve or explicitly accept historical accounting limitations.
2. Record writer states; pause relevant writers and drain running work during
   an approved maintenance window. Freeze the preview inputs and output target.
3. Back up the deployed SQL and install only the approved file atomically,
   preserving permissions. Verify its checksum inside the running environment.
4. Obtain a read-only repeatable-read source snapshot. Compute exact-base/new
   candidates separately from production output and compare them to the frozen
   target. Require unique keys and no non-weight differences between shared
   base/new candidate keys. Review differences from stored output separately.
5. After write approval, retain durable typed candidate tables, a full-row
   before snapshot, intended inserted keys, intended weight-update keys and
   provenance/checksums. Ensure backups are recoverable before target writes.
6. In one explicit transaction under a bounded target write lock, assert the
   target still matches the preview. Insert only reviewed missing REIT keys;
   fail on conflicts. Update only weights on reviewed existing keys. Assert
   exact approved counts, no deletion/duplicates, unchanged existing non-weight
   columns, no changes outside the manifest, valid weights/dividends, and the
   expected preset tickers. Save full-row after images. Commit only if all
   assertions pass; otherwise roll back the transaction.
7. Verify existing authorized read APIs, presets and downloaded subsets; check
   holdings/dividends and risk/exposure coverage. Leave NAV-return and benchmark
   tables unchanged. Distinguish unrelated source-freshness failures. Restore
   recorded writer states only after success.
8. For rollback, pause/drain writers again. Guard every intended key against
   its saved after image; stop if newer writes differ. Restore the backed-up SQL
   atomically. In one locked transaction, delete only manifest inserts that
   were absent before and restore only manifest weights from before images.
   Verify equality with the before snapshot on intended keys and no changes
   elsewhere. Commit only after assertions pass. Later daily writes require
   separate inventory before rollback; never delete all REIT tickers or rerun
   old whole-history SQL as a substitute for restoring the manifest.

No production repair or deployment is authorized by this document or by approval
to commit/push this feature branch. The IBKR HTTP 403 and silent-success issues
remain outside the scope of this change.
