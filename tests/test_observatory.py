import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import pytest

from observatory import checks as C
from observatory.run import incidents, run
from observatory.suite import Fetcher, run_suite

FIX = Path(__file__).parent / "fixtures"
NOW = datetime(2026, 12, 1, 21, 0, tzinfo=UTC)


def test_freshness_thresholds():
    assert C.freshness("d", "f", "2026-12-01T20:00:00+00:00", NOW, 2, 5).status == C.PASS
    assert C.freshness("d", "f", "2026-12-01T18:00:00+00:00", NOW, 2, 5).status == C.WARN
    assert C.freshness("d", "f", "2026-12-01 10:00:00", NOW, 2, 5).status == C.FAIL  # naive = UTC
    assert C.freshness("d", "f", None, NOW, 2, 5).status == C.FAIL


def test_volume_zscore_and_monotonic_tables():
    hist = [100, 102, 98, 101, 99, 100]
    assert C.volume("d", "v", 101, hist).status == C.PASS
    assert C.volume("d", "v", 140, hist).status == C.FAIL
    assert C.volume("d", "v", 50, [1, 2]).status == C.PASS  # baseline still building
    assert C.volume("d", "v", 90, [100], must_not_decrease=True).status == C.FAIL
    grow = [100, 120, 140, 160, 180, 200]
    assert C.volume("d", "v", 400, grow, must_not_decrease=True).status == C.PASS  # growth is expected


def test_schema_drift_classification():
    base_schema = [{"name": "a", "type": "INT"}, {"name": "b", "type": "TEXT"}]
    r, base = C.schema_drift("d", base_schema, None)
    assert r.status == C.PASS
    added, _ = C.schema_drift("d", base_schema + [{"name": "c", "type": "INT"}], base)
    removed, _ = C.schema_drift("d", base_schema[:1], base)
    retyped, _ = C.schema_drift("d", [{"name": "a", "type": "BIGINT"}, {"name": "b", "type": "TEXT"}], base)
    assert (added.status, removed.status, retyped.status) == (C.WARN, C.FAIL, C.FAIL)
    assert "removed ['b']" in removed.message and "type changed ['a']" in retyped.message


def test_psi():
    e = C.histogram([1, 2, 3, 4, 5] * 20, [2, 3, 4])
    assert C.psi(e, e) == pytest.approx(0, abs=1e-9)
    shifted = C.histogram([5] * 100, [2, 3, 4])
    assert C.psi(e, shifted) > 0.25
    r, _ = C.distribution_drift("d", "x", [5] * 100, [2, 3, 4], e)
    assert r.status == C.FAIL


def test_completeness_and_validity():
    assert C.null_rate("d", "n", [1, None, 2, 3], 0.0).status == C.FAIL
    assert C.required_members("d", "m", {"a", "b"}, {"a", "b", "c"}).message == "missing ['c']"
    assert C.in_range("d", "r", [1, 2, 99], 0, 10).status == C.FAIL


def test_suite_runs_every_dataset_on_real_producer_outputs():
    results, base = run_suite(Fetcher(FIX), NOW, {}, {})
    assert {r.dataset for r in results} == {"air_quality", "earthquakes", "wikipedia", "fx"}
    assert not [r for r in results if r.status == C.ERROR]
    by = {(r.dataset, r.check): r for r in results}
    assert by[("air_quality", "all_cities_reporting")].status == C.PASS
    assert by[("fx", "key_currencies")].status == C.PASS
    assert by[("earthquakes", "scd2_one_current_row")].status == C.PASS
    assert {"schema:air_quality", "hist:earthquakes:mag"} <= set(base)


def test_broken_producer_is_detected(tmp_path):
    local = tmp_path / "mirror"
    shutil.copytree(FIX, local)
    latest = json.loads((local / "air_quality/data/latest.json").read_text())
    (local / "air_quality/data/latest.json").write_text(json.dumps([r for r in latest if r["city"] != "Sylhet"]))
    meta = json.loads((local / "fx/data/meta.json").read_text())
    meta["schema"] = meta["schema"][:-1]
    (local / "fx/data/meta.json").write_text(json.dumps(meta))
    shutil.rmtree(local / "wikipedia")  # producer down
    _, base = run_suite(Fetcher(FIX), NOW, {}, {})
    results, _ = run_suite(Fetcher(local), NOW, {}, base)
    by = {(r.dataset, r.check): r for r in results}
    assert by[("air_quality", "all_cities_reporting")].message == "missing ['Sylhet']"
    assert by[("fx", "schema")].status == C.FAIL
    assert by[("wikipedia", "fetch")].status == C.ERROR


def test_incidents_open_and_resolve():
    t = pd.Timestamp("2026-12-01")
    rows = [("d", "c", s, t + pd.Timedelta(hours=6 * i), f"m{i}") for i, s in enumerate(["pass", "warn", "fail", "pass", "fail"])]
    df = pd.DataFrame(rows, columns=["dataset", "check", "status", "run_at", "message"])
    inc = incidents(df)
    assert len(inc) == 2
    assert inc[0]["resolved_at"] is None and inc[0]["runs"] == 1
    assert inc[1]["worst"] == "fail" and inc[1]["runs"] == 2 and inc[1]["resolved_at"] == t + pd.Timedelta(hours=18)


def test_runs_accumulate_history(tmp_path):
    s1 = run(tmp_path / "store", tmp_path / "site", FIX, NOW)
    s2 = run(tmp_path / "store", tmp_path / "site", FIX, NOW.replace(hour=23))
    assert s1["runs_stored"] == 1 and s2["runs_stored"] == 2
    status = json.loads((tmp_path / "site/data/status.json").read_text())
    assert set(status["datasets"]) == {"air_quality", "earthquakes", "wikipedia", "fx"}
    hist = json.loads((tmp_path / "site/data/history.json").read_text())
    assert all(len(v) == 2 for v in hist.values())
