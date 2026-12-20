# REIT holding returns

## Behavior and scope

`holding_returns_materialize.sql` includes `REIT` alongside `ETF`, `COMMON`,
`ADR`, and `GDR` in the positions, dividends, and trades CTEs. Including all
three sources is necessary for consistent holding values, executed trades,
dividend amounts, and returns. The existing formulas, FX/short conventions,
calendar filters, conflict keys, and upsert behavior are unchanged.

A repository-wide audit found no other security-category allowlists to extend.
Source cleaners and merge statements already preserve REIT classifications.
The BUY/SELL trade filter and dividend report-date/ex-date filter remain intact.

History added ADR in `1a092a5`, corrected its trade-filter typo in `4ff0ed2`,
and added GDR to all three lists in `87dfadd`. No documented rationale for
excluding REITs was found; that does not prove the original authors' intent.

The website fund covariance preset reads each account's latest holding-return
rows. REIT inclusion therefore repairs preset eligibility after materialization.
No website API or covariance-generation change is required.

## Downstream effects

- REIT history becomes available to holding summaries, CSVs, received-dividend
  answers, ownership checks, and rankings that read `holding_returns`.
- Adding REIT values changes every supported holding's weight denominator on
  affected account dates. Repairing only the REIT ticker leaves inconsistent
  portfolio weights; recalculate or update the complete account/date weights.
- Fund and aggregate risk/exposure views change with coverage and weights.
- NAV-based `fund_returns` and `all_fund_returns` use `delta_nav`, not holding
  returns. Benchmark calculations and raw-position views are independent.
- Existing liquidation rows retain the prior-share/execution-value convention
  with zero closing weight. Presets do not filter positive weights, so an exit
  date can include a sold security, as for existing supported categories.
- Existing integrity checks validate schema, dates, and related portfolio data;
  they do not establish per-security completeness in holding returns.

## Historical repair and deployment

See [the review and repair safeguards](reit-final-review.md) before approving a
production repair. The ordinary daily materialization only recalculates a short
rolling window and is not a complete historical backfill.

Full replay can also update pre-existing differences between raw history and
stored returns. Prefer a reviewed manifest that inserts missing REIT rows and
updates only existing weights; approve unrelated historical corrections
separately. Include the previous trading observation as seed context because
`start_date` is excluded from output. Larger context may be needed when prior
observations are missing. Include trade-only exit dates and reconcile corporate
transactions, first-position basis, dividends, and source/calendar completeness.

A latest-date, selected-account repair can restore immediate preset coverage
without full historical repair. It still needs source validation, all closing
holding weights, a before/after manifest, rollback material, and separate
production-write approval. It does not establish complete historical returns.

## Isolated regression tests

The tests execute the real SQL on synthetic fixtures in temporary tables and
roll back each test. They import no Airflow tasks or application `.env` files.
Set an explicit local-only test DSN; otherwise tests skip. With the project's
Python dependencies installed and a local Docker daemon:

```bash
docker run --detach --rm --name sf-reit-validation \
  --publish 127.0.0.1:55432:5432 --tmpfs /var/lib/postgresql/data \
  -e POSTGRES_DB=sf_reit_test -e POSTGRES_USER=sf_reit_test \
  -e POSTGRES_PASSWORD=local-fixture-only postgres:16
# Wait for readiness before running tests.
docker exec sf-reit-validation pg_isready -U sf_reit_test -d sf_reit_test
SF_TEST_POSTGRES_DSN='host=127.0.0.1 port=55432 dbname=sf_reit_test user=sf_reit_test password=local-fixture-only' \
  .venv/bin/python -m unittest discover -s tests -v
.venv/bin/ruff check .
.venv/bin/ruff format --check .
docker stop sf-reit-validation
```

The example password is deliberately synthetic and only for the disposable test
instance. Coverage includes entry/addition/partial sale/exit, dividends,
short/FX behavior, supported and unsupported categories, normalization, account
isolation, seed boundaries, idempotency, and independent NAV/benchmark tables.
