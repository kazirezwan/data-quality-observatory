"""python -m observatory.run --store store --site _site [--local DIR --now ISO]"""
from __future__ import annotations

import argparse
import json
import shutil
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from observatory.checks import PASS, SEVERITY
from observatory.suite import DATASETS, Fetcher, run_suite

SITE_SRC = Path(__file__).resolve().parents[1] / "site"
RESULTS = "results.parquet"
BASELINES = "baselines.json"


def load_store(store: Path) -> tuple[pd.DataFrame, dict]:
    res = pd.read_parquet(store / RESULTS) if (store / RESULTS).exists() else pd.DataFrame()
    base = json.loads((store / BASELINES).read_text()) if (store / BASELINES).exists() else {}
    return res, base


def numeric_history(res: pd.DataFrame) -> dict:
    hist = defaultdict(list)
    if res.empty:
        return hist
    vol = res[(res["kind"] == "volume") & res["value"].notna()].sort_values("run_at")
    for (ds, chk), g in vol.groupby(["dataset", "check"]):
        hist[(ds, chk)] = [float(v) for v in g["value"]]
    return hist


def incidents(res: pd.DataFrame) -> list[dict]:
    """Consecutive non-passing runs of a check form one incident."""
    out = []
    for (ds, chk), g in res.sort_values("run_at").groupby(["dataset", "check"]):
        current = None
        for row in g.itertuples():
            if row.status != PASS:
                if current is None:
                    current = {"dataset": ds, "check": chk, "opened_at": row.run_at, "worst": row.status, "runs": 0, "last_message": ""}
                current["runs"] += 1
                current["last_message"] = row.message
                if SEVERITY[row.status] > SEVERITY[current["worst"]]:
                    current["worst"] = row.status
            elif current is not None:
                current["resolved_at"] = row.run_at
                out.append(current)
                current = None
        if current is not None:
            current["resolved_at"] = None
            out.append(current)
    return sorted(out, key=lambda i: i["opened_at"], reverse=True)


def run(store: Path, site: Path, local: Path | None = None, now: datetime | None = None) -> dict:
    now = now or datetime.now(UTC)
    res, base = load_store(store)
    results, new_base = run_suite(Fetcher(local), now, numeric_history(res), base)
    run_at = now.replace(tzinfo=None, microsecond=0)
    new = pd.DataFrame([{**r.as_dict(), "value": float(r.value) if isinstance(r.value, (int, float)) else None,
                         "value_text": None if isinstance(r.value, (int, float)) or r.value is None else str(r.value), "run_at": run_at}
                        for r in results])
    allres = pd.concat([res, new], ignore_index=True) if not res.empty else new
    allres = allres[allres["run_at"] >= run_at - pd.Timedelta(days=90)]  # retention: 90 days
    store.mkdir(parents=True, exist_ok=True)
    allres.to_parquet(store / RESULTS, index=False, compression="zstd")
    (store / BASELINES).write_text(json.dumps(new_base, indent=1, sort_keys=True))
    summary = publish(allres, new, site, now)
    return summary


def publish(allres: pd.DataFrame, latest: pd.DataFrame, out: Path, now: datetime) -> dict:
    if out.exists():
        shutil.rmtree(out)
    shutil.copytree(SITE_SRC, out)
    data = out / "data"
    data.mkdir(exist_ok=True)
    status = {}
    for ds, cfg in DATASETS.items():
        rows = latest[latest["dataset"] == ds]
        worst = max(rows["status"], key=lambda s: SEVERITY[s]) if len(rows) else "error"
        status[ds] = {**cfg, "status": worst, "checks": len(rows), "failing": int((rows["status"] != PASS).sum()),
                      "url": f"https://kazirezwan.github.io/{cfg['repo']}/"}
    week = allres[allres["run_at"] >= allres["run_at"].max() - pd.Timedelta(days=7)]
    strip = {f"{ds}|{chk}": [[t.isoformat(), s] for t, s in zip(g["run_at"], g["status"], strict=True)]
             for (ds, chk), g in week.sort_values("run_at").groupby(["dataset", "check"])}
    inc = incidents(allres)
    to_json = lambda df: json.loads(df.to_json(orient="records", date_format="iso"))  # noqa: E731
    (data / "status.json").write_text(json.dumps({"generated_at": now.isoformat(timespec="seconds"), "datasets": status,
                                                  "results": to_json(latest.drop(columns=["run_at"]))}, indent=1))
    (data / "history.json").write_text(json.dumps(strip))
    (data / "incidents.json").write_text(json.dumps(inc, default=str))
    trend = to_json(allres[allres["kind"].isin(["volume", "distribution", "freshness"])][["run_at", "dataset", "check", "value"]])
    (data / "trends.json").write_text(json.dumps(trend))
    return {"checks": len(latest), "by_status": latest["status"].value_counts().to_dict(),
            "open_incidents": sum(1 for i in inc if i["resolved_at"] is None), "runs_stored": int(allres["run_at"].nunique())}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--store", default="store")
    ap.add_argument("--site", default="_site")
    ap.add_argument("--local", default=None)
    ap.add_argument("--now", default=None)
    a = ap.parse_args()
    now = datetime.fromisoformat(a.now) if a.now else None
    print(json.dumps(run(Path(a.store), Path(a.site), Path(a.local) if a.local else None, now), indent=1, default=str))
