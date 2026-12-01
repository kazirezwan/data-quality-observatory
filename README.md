# Data quality observatory

[![Observatory](https://github.com/kazirezwan/data-quality-observatory/actions/workflows/observatory.yml/badge.svg)](https://github.com/kazirezwan/data-quality-observatory/actions/workflows/observatory.yml)

**Live status page:** https://kazirezwan.github.io/data-quality-observatory/ · every 6 hours

Pipelines that only test themselves miss the failures their consumers see: a stale deploy, a silently
dropped column, a city that stopped reporting, a distribution that drifted. This repo is the
**consumer-side observability layer** for four live data products. It reads their *published* outputs over
HTTPS exactly as a user would, runs about 30 checks, keeps the history, and opens and closes incidents.

| Data product | Repo | Cadence |
|---|---|---|
| Bangladesh air quality | [dhaka-air-quality-pipeline](https://github.com/kazirezwan/dhaka-air-quality-pipeline) | daily |
| Earthquake SCD2 history | [earthquake-scd2-pipeline](https://github.com/kazirezwan/earthquake-scd2-pipeline) | 3-hourly |
| Wikipedia trends | [wikipedia-trends-pipeline](https://github.com/kazirezwan/wikipedia-trends-pipeline) | daily |
| FX rates static API | [fx-rates-static-api](https://github.com/kazirezwan/fx-rates-static-api) | daily |

Each producer publishes a `meta.json` contract (generated time, row counts, schema, run stats), which is
what makes generic checks possible.

## Checks

| Kind | Rule |
|---|---|
| Freshness | pipeline run age and newest-data age against each product's cadence (warn at about 1.5×, fail at about 3×) |
| Volume | z-score of row counts against the last 14 runs (needs 5 runs first); **accumulating tables must never shrink** |
| Schema | hash of `(column, type)` pairs; removed/retyped columns → fail, added columns → warn |
| Completeness | all 8 cities, key currencies incl. BDT, 25 top articles per wiki, PM2.5 null rate |
| Validity | PM2.5 0–1000, magnitudes −2–10, EUR/USD 0.6–1.8, BDT/USD 80–250, positive view counts |
| Integrity | exactly one current SCD2 row per earthquake; FX history sorted and unique |
| Distribution | **PSI** of PM2.5 (7-day daily means) and magnitudes (7-day M2.5+) against the last *accepted* baseline; a failing distribution is never adopted as the new baseline |
| Availability | an unreachable or unparseable producer is recorded as `error` instead of crashing the run |

Incidents are runs of consecutive non-passing results per check, with worst severity, open/resolve times and
the last message. Results (90-day retention) and baselines are versioned on the `data` branch.

## Tests

`pytest` (9 tests) on **real outputs captured from the four producers' offline runs** (`tests/fixtures/`):
freshness thresholds and naive timestamps, z-scores and monotonic tables, schema-drift classification, PSI
(identical = 0, shifted > 0.25), completeness/validity primitives, the full suite on all four products, a
deliberately broken mirror (missing city, dropped column, producer down), incident open/resolve logic, and
history accumulation across runs.

```bash
pip install -r requirements.txt && pytest -q
python -m observatory.run --store /tmp/s --site /tmp/site --local tests/fixtures --now 2026-12-02T09:00:00+00:00
python -m observatory.run --store store --site _site     # live
```

MIT licence.
