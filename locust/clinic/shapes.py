"""Load shapes for the experiments, picked with SHAPE=step|spike|ramp (none = -u/-r/-t).

Every shape writes stages.csv in RESULTS_DIR: one row each time the target user count
changes, with UTC and epoch-ms times, so a run lines up with faults.csv (E5) and the
CloudWatch / Grafana graphs.

step  (E1, E6)  start with STEP_START users, add STEP_ADD every STEP_SECONDS. At the end
                of each step it records throughput, p50/p95/p99 and the error rate of the
                last ~10 s to steps.csv, and stops once p95 > SLO_P95_MS or errors >
                SLO_ERROR_PCT (the proposal's stop rule). summary.json then names the max
                sustainable throughput: the best step that met both.
spike (E4, E5)  SPIKE_BASE users, then at SPIKE_AT seconds jump to SPIKE_PEAK within a few
                seconds (SPIKE_RATE users/s), hold SPIKE_HOLD seconds, fall back to
                SPIKE_BASE for SPIKE_FADE seconds. A flash crowd.
ramp            grow linearly to RAMP_USERS over RAMP_SECONDS, then hold for RAMP_HOLD.
"""

import csv
import json
import os
import time
from datetime import datetime, timezone

from locust import LoadTestShape


def _env(name, default, cast=int):
    try:
        return cast(os.environ.get(name, default))
    except ValueError:
        return cast(default)


def _results_path(directory, name):
    if directory:
        os.makedirs(directory, exist_ok=True)
    return os.path.join(directory, name)


def _utc(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class StagedShape(LoadTestShape):
    """Base: logs a stages.csv row whenever the target changes."""

    stage_name = ""

    def __init__(self):
        super().__init__()
        self._last_target = None
        self.results_dir = os.environ.get("RESULTS_DIR", "")  # read once: every file of a run goes to one place

    def mark(self, stage, users, rate):
        """Called by tick with the target it is about to return."""
        if (stage, users) == self._last_target:
            return
        self._last_target = (stage, users)
        now = time.time()
        path = _results_path(self.results_dir, "stages.csv")
        new = not os.path.exists(path)
        with open(path, "a", newline="") as f:
            w = csv.writer(f)
            if new:
                w.writerow(["utc", "epoch_ms", "run_s", "stage", "users", "spawn_rate"])
            w.writerow([_utc(now), int(now * 1000), round(self.get_run_time(), 1), stage, users, rate])
        print(f"{_utc(now)} stage={stage} users={users}", flush=True)


class StepShape(StagedShape):
    def __init__(self):
        super().__init__()
        self.start = _env("STEP_START", 10)
        self.add = _env("STEP_ADD", 10)
        self.seconds = _env("STEP_SECONDS", 60)
        self.max = _env("STEP_MAX", 500)
        self.rate = _env("STEP_SPAWN_RATE", 0, float) or max(1.0, self.add / 5.0)  # each step ramps in ~5 s
        self.slo_p95 = _env("SLO_P95_MS", 500, float)
        self.slo_err = _env("SLO_ERROR_PCT", 1.0, float)
        self.stop_on_slo = _env("STOP_ON_SLO", 1) == 1
        self._step = -1
        self._steps = []  # one dict per finished step
        self._stopped = False

    def users_at(self, step):
        return self.start + step * self.add

    def tick(self):
        if self._stopped:
            return None
        step = int(self.get_run_time() // self.seconds)
        if step != self._step:
            if self._step >= 0 and self._finish_step(self._step):
                self._stopped = True
                self._write_summary()
                return None
            self._step = step
        users = self.users_at(step)
        if users > self.max:
            self._stopped = True
            self._write_summary()
            return None
        self.mark(f"step-{step + 1}", users, self.rate)
        return users, self.rate

    def _finish_step(self, step):
        """Record the last ~10 s of the step; True means the SLO broke and the test stops."""
        total = self.runner.stats.total
        rps = total.current_rps or 0.0
        fails = total.current_fail_per_sec or 0.0
        err_pct = 100.0 * fails / rps if rps else 0.0
        p = {q: total.get_current_response_time_percentile(q) or 0 for q in (0.5, 0.95, 0.99)}
        row = {"step": step + 1, "users": self.users_at(step), "rps": round(rps, 1), "error_pct": round(err_pct, 2),
               "p50_ms": p[0.5], "p95_ms": p[0.95], "p99_ms": p[0.99],
               "met_slo": p[0.95] <= self.slo_p95 and err_pct <= self.slo_err, "utc": _utc(time.time())}
        self._steps.append(row)
        path = _results_path(self.results_dir, "steps.csv")
        new = not os.path.exists(path)
        with open(path, "a", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(row))
            if new:
                w.writeheader()
            w.writerow(row)
        print(f"step {row['step']}: {row['users']} users, {row['rps']} req/s, p95 {row['p95_ms']} ms, "
              f"errors {row['error_pct']}% {'ok' if row['met_slo'] else 'OVER THE SLO'}", flush=True)
        return self.stop_on_slo and not row["met_slo"]

    def _write_summary(self):
        ok = [s for s in self._steps if s["met_slo"]]
        best = max(ok, key=lambda s: s["rps"]) if ok else None
        summary = {
            "shape": "step",
            "slo": {"p95_ms": self.slo_p95, "error_pct": self.slo_err},
            "max_sustainable": best,  # the best step that met the SLO (proposal §5.4, E1)
            "stopped_by_slo": bool(self._steps) and not self._steps[-1]["met_slo"],
            "steps": self._steps,
        }
        with open(_results_path(self.results_dir, "summary.json"), "w") as f:
            json.dump(summary, f, indent=2)
        if best:
            print(f"max sustainable: {best['rps']} req/s at {best['users']} users (p95 {best['p95_ms']} ms)", flush=True)


class SpikeShape(StagedShape):
    def __init__(self):
        super().__init__()
        self.base = _env("SPIKE_BASE", 20)
        self.peak = _env("SPIKE_PEAK", 300)
        self.at = _env("SPIKE_AT", 30)
        self.hold = _env("SPIKE_HOLD", 60)
        self.fade = _env("SPIKE_FADE", 60)
        self.rate = _env("SPIKE_RATE", 0, float) or max(1.0, self.peak / 3.0)  # the crowd arrives in ~3 s

    def tick(self):
        t = self.get_run_time()
        if t < self.at:
            self.mark("baseline", self.base, self.rate)
            return self.base, self.rate
        if t < self.at + self.hold:
            self.mark("spike", self.peak, self.rate)
            return self.peak, self.rate
        if t < self.at + self.hold + self.fade:
            self.mark("fade", self.base, self.rate)
            return self.base, self.rate
        return None


class RampShape(StagedShape):
    def __init__(self):
        super().__init__()
        self.users = _env("RAMP_USERS", 100)
        self.seconds = _env("RAMP_SECONDS", 120)
        self.hold = _env("RAMP_HOLD", 180)

    def tick(self):
        t = self.get_run_time()
        if t < self.seconds:
            users = max(1, int(self.users * t / self.seconds))
            # one stages.csv row per 10% of the ramp, not per tick
            self.mark("ramp", users - users % max(1, self.users // 10), self.users)
            return users, float(self.users)
        if t < self.seconds + self.hold:
            self.mark("hold", self.users, float(self.users))
            return self.users, float(self.users)
        return None


SHAPES = {"step": StepShape, "spike": SpikeShape, "ramp": RampShape}


def pick(name):
    """The shape class for SHAPE, or None for a plain -u/-r/-t run."""
    if not name or name == "none":
        return None
    if name not in SHAPES:
        raise SystemExit(f"SHAPE={name!r}: use one of {', '.join(SHAPES)} or none")
    return SHAPES[name]
