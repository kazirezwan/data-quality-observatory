"""Check primitives. Each returns a Result; none of them raise on bad data."""
from __future__ import annotations

import hashlib
import json
import math
from dataclasses import asdict, dataclass
from datetime import UTC, datetime

PASS, WARN, FAIL, ERROR = "pass", "warn", "fail", "error"
SEVERITY = {PASS: 0, WARN: 1, FAIL: 2, ERROR: 3}


@dataclass
class Result:
    dataset: str
    check: str
    kind: str
    status: str
    value: float | str | None
    threshold: str
    message: str

    def as_dict(self):
        return asdict(self)


def parse_ts(s: str) -> datetime:
    s = s.replace("Z", "+00:00")
    if len(s) == 10:
        s += "T00:00:00"
    t = datetime.fromisoformat(s.replace(" ", "T"))
    return t if t.tzinfo else t.replace(tzinfo=UTC)


def freshness(ds, name, ts: str | None, now: datetime, warn_h: float, fail_h: float) -> Result:
    if not ts:
        return Result(ds, name, "freshness", FAIL, None, f"<= {warn_h} h", "timestamp missing")
    age = (now - parse_ts(ts)).total_seconds() / 3600
    status = PASS if age <= warn_h else WARN if age <= fail_h else FAIL
    return Result(ds, name, "freshness", status, round(age, 1), f"warn > {warn_h} h, fail > {fail_h} h", f"{age:.1f} h old (as of {ts})")


def volume(ds, name, value: float, history: list[float], z_warn=3.0, z_fail=5.0, must_not_decrease=False) -> Result:
    if must_not_decrease and history and value < history[-1]:
        return Result(ds, name, "volume", FAIL, value, "must not decrease", f"dropped from {history[-1]} to {value}")
    if len(history) < 5:
        return Result(ds, name, "volume", PASS, value, "needs 5 runs of history", f"{value} (baseline still building: {len(history)} runs)")
    recent = history[-14:]
    mean = sum(recent) / len(recent)
    sd = math.sqrt(sum((x - mean) ** 2 for x in recent) / (len(recent) - 1)) or max(abs(mean) * 0.01, 1.0)
    z = (value - mean) / sd
    if must_not_decrease:
        z = min(z, 0) if value >= recent[-1] else z  # growth of an accumulating table is expected
    status = PASS if abs(z) < z_warn else WARN if abs(z) < z_fail else FAIL
    return Result(ds, name, "volume", status, value, f"|z| < {z_warn} (warn) / {z_fail} (fail)", f"{value} vs mean {mean:.1f} over {len(recent)} runs (z = {z:+.2f})")


def schema_hash(schema: list[dict]) -> str:
    canon = json.dumps(sorted((c["name"], c["type"]) for c in schema))
    return hashlib.sha256(canon.encode()).hexdigest()[:16]


def schema_drift(ds, schema: list[dict], baseline: dict | None) -> tuple[Result, dict]:
    h = schema_hash(schema)
    cols = {c["name"]: c["type"] for c in schema}
    if not baseline:
        return Result(ds, "schema", "schema", PASS, h, "matches baseline", f"baseline recorded ({len(cols)} columns)"), {"hash": h, "columns": cols}
    if baseline["hash"] == h:
        return Result(ds, "schema", "schema", PASS, h, "matches baseline", f"{len(cols)} columns unchanged"), baseline
    old = baseline["columns"]
    added, removed = sorted(set(cols) - set(old)), sorted(set(old) - set(cols))
    retyped = sorted(c for c in set(cols) & set(old) if cols[c] != old[c])
    status = FAIL if removed or retyped else WARN  # additive changes are usually safe
    msg = "; ".join(x for x in [f"added {added}" if added else "", f"removed {removed}" if removed else "",
                                f"type changed {retyped}" if retyped else ""] if x)
    return Result(ds, "schema", "schema", status, h, "matches baseline", msg), {"hash": h, "columns": cols}


def null_rate(ds, name, values: list, max_rate: float) -> Result:
    if not values:
        return Result(ds, name, "completeness", FAIL, None, f"<= {max_rate:.0%}", "no values")
    rate = sum(v is None for v in values) / len(values)
    return Result(ds, name, "completeness", PASS if rate <= max_rate else FAIL, round(rate, 4), f"<= {max_rate:.0%}", f"{rate:.1%} null of {len(values)}")


def required_members(ds, name, present: set, required: set) -> Result:
    missing = sorted(required - present)
    return Result(ds, name, "completeness", FAIL if missing else PASS, len(present), f"includes {sorted(required)}",
                  f"missing {missing}" if missing else f"all {len(required)} present")


def in_range(ds, name, values: list[float], lo: float, hi: float) -> Result:
    vals = [v for v in values if v is not None]
    bad = [v for v in vals if not lo <= v <= hi]
    return Result(ds, name, "validity", FAIL if bad else PASS, len(bad), f"all in [{lo}, {hi}]",
                  f"{len(bad)} of {len(vals)} outside, e.g. {bad[:3]}" if bad else f"{len(vals)} values in range")


def histogram(values: list[float], edges: list[float]) -> list[float]:
    counts = [0] * (len(edges) + 1)
    for v in values:
        i = sum(v >= e for e in edges)
        counts[i] += 1
    n = max(len(values), 1)
    return [c / n for c in counts]


def psi(expected: list[float], actual: list[float], eps: float = 1e-4) -> float:
    """Population Stability Index between two binned distributions."""
    return float(sum((a - e) * math.log((a + eps) / (e + eps)) for e, a in zip(expected, actual, strict=True)))


def distribution_drift(ds, name, values: list[float], edges: list[float], baseline: list[float] | None, warn=0.1, fail=0.25) -> tuple[Result, list[float]]:
    hist = histogram(values, edges)
    if baseline is None:
        return Result(ds, name, "distribution", PASS, 0.0, f"PSI < {warn} (warn) / {fail} (fail)", "baseline recorded"), hist
    p = psi(baseline, hist)
    status = PASS if p < warn else WARN if p < fail else FAIL
    return Result(ds, name, "distribution", status, round(p, 4), f"PSI < {warn} (warn) / {fail} (fail)", f"PSI = {p:.3f} over {len(values)} values"), hist
