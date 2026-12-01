"""The monitored data products and the checks run against each of them."""
from __future__ import annotations

import json
import time
from datetime import datetime
from pathlib import Path

import requests

from observatory import checks as C

PAGES = "https://kazirezwan.github.io"
DATASETS = {
    "air_quality": {"repo": "dhaka-air-quality-pipeline", "title": "Bangladesh air quality", "cadence_h": 24},
    "earthquakes": {"repo": "earthquake-scd2-pipeline", "title": "Earthquake SCD2 history", "cadence_h": 3},
    "wikipedia": {"repo": "wikipedia-trends-pipeline", "title": "Wikipedia trends", "cadence_h": 24},
    "fx": {"repo": "fx-rates-static-api", "title": "FX rates static API", "cadence_h": 24},
}


class Fetcher:
    """Reads producer outputs over HTTPS (or from a local mirror for tests)."""

    def __init__(self, local: Path | None = None, attempts: int = 4):
        self.local, self.attempts, self.session = local, attempts, requests.Session()

    def json(self, dataset: str, path: str):
        if self.local:
            return json.loads((self.local / dataset / path).read_text())
        url = f"{PAGES}/{DATASETS[dataset]['repo']}/{path}"
        last = None
        for i in range(self.attempts):
            try:
                r = self.session.get(url, params={"t": int(time.time())}, timeout=30,  # bust CDN caches
                                     headers={"User-Agent": "data-quality-observatory/1.0 (+https://github.com/kazirezwan/data-quality-observatory)"})
                r.raise_for_status()
                return r.json()
            except (requests.RequestException, ValueError) as e:
                last = e
                time.sleep(2 * 2**i)
        raise RuntimeError(f"{url}: {last}")


MAG_EDGES = [1.0, 2.0, 2.5, 3.0, 3.5, 4.0, 4.5, 5.0, 6.0]
PM_EDGES = [15, 25, 35, 50, 75, 100, 150]


def run_suite(f: Fetcher, now: datetime, history: dict, baselines: dict) -> tuple[list[C.Result], dict]:
    """history: {(dataset, check): [previous numeric values]}; baselines: persisted schema hashes / histograms."""
    results: list[C.Result] = []
    new_base = dict(baselines)

    def keep_baseline_on_failure(r, key):
        # a drifted distribution must not silently become the new normal
        if r.status == C.FAIL and key in baselines:
            new_base[key] = baselines[key]

    def guard(ds, fn):
        try:
            fn()
        except Exception as e:  # a producer being down is itself a finding
            results.append(C.Result(ds, "fetch", "availability", C.ERROR, None, "outputs reachable and parseable", str(e)[:300]))

    def common(ds, meta, rows_value, rows_check, accumulating=False):
        cad = DATASETS[ds]["cadence_h"]
        results.append(C.freshness(ds, "pipeline_freshness", meta.get("generated_at"), now, warn_h=cad * 1.5 + 1, fail_h=cad * 3 + 2))
        results.append(C.volume(ds, rows_check, rows_value, history.get((ds, rows_check), []), must_not_decrease=accumulating))
        r, new_base[f"schema:{ds}"] = C.schema_drift(ds, meta.get("schema", []), baselines.get(f"schema:{ds}"))
        results.append(r)

    def air():
        meta = f.json("air_quality", "data/meta.json")
        common("air_quality", meta, meta["overall"]["rows"], "hourly_rows", accumulating=True)
        results.append(C.freshness("air_quality", "data_freshness", meta["overall"]["last_hour"] + "+06:00", now, 30, 54))
        latest = f.json("air_quality", "data/latest.json")
        results.append(C.required_members("air_quality", "all_cities_reporting", {r["city"] for r in latest},
                                          {"Dhaka", "Chattogram", "Khulna", "Rajshahi", "Sylhet", "Barishal", "Rangpur", "Mymensingh"}))
        results.append(C.null_rate("air_quality", "pm2_5_nulls_latest", [r.get("pm2_5_24h") for r in latest], 0.0))
        daily = f.json("air_quality", "data/daily.json")
        results.append(C.in_range("air_quality", "pm2_5_plausible", [d["pm2_5"] for d in daily], 0, 1000))
        last_days = sorted({d["day"] for d in daily})[-7:]
        r, new_base["hist:air_quality:pm2_5"] = C.distribution_drift(
            "air_quality", "pm2_5_distribution_7d", [d["pm2_5"] for d in daily if d["day"] in last_days], PM_EDGES,
            baselines.get("hist:air_quality:pm2_5"))
        keep_baseline_on_failure(r, "hist:air_quality:pm2_5")
        results.append(r)

    def quakes():
        meta = f.json("earthquakes", "data/meta.json")
        common("earthquakes", meta, meta["overall"]["events"], "events_tracked", accumulating=True)
        o = meta["overall"]
        if o["current_rows"] != o["events"]:
            results.append(C.Result("earthquakes", "scd2_one_current_row", "integrity", C.FAIL, o["current_rows"], "current rows == events", f"{o['current_rows']} current rows for {o['events']} events"))
        else:
            results.append(C.Result("earthquakes", "scd2_one_current_row", "integrity", C.PASS, o["current_rows"], "current rows == events", "exactly one current row per event"))
        results.append(C.freshness("earthquakes", "latest_event_age", o["last_event"], now, 6, 24))
        recent = f.json("earthquakes", "data/recent.json")
        mags = [e["mag"] for e in recent]
        results.append(C.in_range("earthquakes", "magnitude_plausible", mags, -2, 10))
        r, new_base["hist:earthquakes:mag"] = C.distribution_drift("earthquakes", "magnitude_distribution_7d", mags, MAG_EDGES, baselines.get("hist:earthquakes:mag"))
        keep_baseline_on_failure(r, "hist:earthquakes:mag")
        results.append(r)

    def wiki():
        meta = f.json("wikipedia", "data/meta.json")
        common("wikipedia", meta, meta["overall"]["rows"], "stored_rows", accumulating=True)
        results.append(C.freshness("wikipedia", "data_freshness", meta["overall"]["last_day"], now, 60, 96))
        top = f.json("wikipedia", "data/top.json")
        per = {}
        for r in top:
            per.setdefault(r["project"], []).append(r)
        for p in meta["projects"]:
            n = len(per.get(p, []))
            results.append(C.Result("wikipedia", f"top25_{p.split('.')[0]}", "completeness", C.PASS if n == 25 else C.FAIL, n, "== 25 rows", f"{n} rows"))
        results.append(C.in_range("wikipedia", "views_positive", [r["views"] for r in top], 1, 1e9))

    def fx():
        meta = f.json("fx", "data/meta.json")
        common("fx", meta, meta["row_counts"]["latest"], "active_currencies")
        results.append(C.freshness("fx", "ecb_fixing_age", meta["overall"]["ecb_last_date"] + "T16:00:00+01:00", now, 80, 120))
        latest = f.json("fx", "api/v1/latest.json")["rates"]
        results.append(C.required_members("fx", "key_currencies", set(latest), {"USD", "GBP", "INR", "JPY", "BDT"}))
        results.append(C.in_range("fx", "usd_per_eur_plausible", [latest["USD"]["rate"]] if "USD" in latest else [], 0.6, 1.8))
        if "BDT" in latest and "USD" in latest:
            bdt_usd = latest["BDT"]["rate"] / latest["USD"]["rate"]
            results.append(C.in_range("fx", "bdt_per_usd_plausible", [round(bdt_usd, 3)], 80, 250))
        hist = f.json("fx", "api/v1/history/USD.json")["data"]
        dates = [d for d, _ in hist]
        results.append(C.Result("fx", "history_sorted_unique", "integrity", C.PASS if dates == sorted(set(dates)) else C.FAIL, len(dates), "sorted, no duplicates", f"{len(dates)} observations"))

    for ds, fn in [("air_quality", air), ("earthquakes", quakes), ("wikipedia", wiki), ("fx", fx)]:
        guard(ds, fn)
    return results, new_base
