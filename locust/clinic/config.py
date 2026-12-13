"""Settings for a load test, read once from environment variables.

Every experiment changes the load through these (run.sh sets them from its flags),
so a run's config is always visible in run.json and the README lists them all.
"""

import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

DEFAULT_TYPES = ["covid-vaccine", "flu-shot"]  # slotstore.DefaultTypes


def _int(name, default):
    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return default


def _float(name, default):
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


@dataclass(frozen=True)
class Config:
    # what the table was seeded with (./setup.sh seed, or the service's SEED_* env)
    seed_clinics: int
    seed_slots_per_type: int
    seed_types: tuple

    # spread = slots across every clinic and type; concentrated = everyone on clinic-1 covid-vaccine
    workload: str

    # think time between a user's actions, seconds (0 = as fast as possible, for max throughput)
    think_min: float
    think_max: float

    # a client retries timeouts, connection errors and 5xx with the SAME idempotency key,
    # waiting backoff_base * 2^n seconds (with jitter, capped at backoff_max) between tries
    max_retries: int
    backoff_base: float
    backoff_max: float
    request_timeout: float

    # where each worker writes its per-request history (empty = no history)
    history_dir: str
    # also record the slot IDs every list returned ("open"); big at high request rates
    history_list_open: bool
    # where shapes write stages.csv / steps.csv / summary.json (empty = current directory)
    results_dir: str

    # E2 "holds only": patients skip the slot list and hold a random seeded slot
    # (SKIP_BROWSE=1), so a big list's JSON doesn't cost the server CPU in the rush
    skip_browse: bool = False


def load():
    return Config(
        seed_clinics=max(1, _int("SEED_CLINICS", 3)),
        seed_slots_per_type=max(1, _int("SEED_SLOTS_PER_TYPE", 8)),
        seed_types=tuple(t.strip() for t in os.environ.get("SEED_TYPES", ",".join(DEFAULT_TYPES)).split(",") if t.strip())
        or tuple(DEFAULT_TYPES),
        workload=os.environ.get("WORKLOAD", "spread"),
        skip_browse=os.environ.get("SKIP_BROWSE", "0") == "1",
        think_min=_float("THINK_MIN", 0.5),
        think_max=_float("THINK_MAX", 1.5),
        max_retries=_int("MAX_RETRIES", 3),
        backoff_base=_float("BACKOFF_BASE", 0.2),
        backoff_max=_float("BACKOFF_MAX", 2.0),
        request_timeout=_float("REQUEST_TIMEOUT", 10.0),
        history_dir=os.environ.get("HISTORY_DIR", ""),
        history_list_open=os.environ.get("HISTORY_LIST_OPEN", "0") == "1",
        results_dir=os.environ.get("RESULTS_DIR", ""),
    )


def seed_slot_ids(seed_slots_per_type, appt_type, types=tuple(DEFAULT_TYPES)):
    """The slot IDs the seed gives one appointment type at every clinic.

    Mirrors slotstore.DemoSlots (used by src/seed and the in-memory store): from 9:00
    UTC on Dec 14 2026, every 15 minutes, each type in its own block of times. Used when
    a list comes back empty, so a concentrated rush keeps trying (and mostly losing)
    slots instead of going quiet.
    """
    day = datetime(2026, 12, 14, 9, 0, tzinfo=timezone.utc)
    t = list(types).index(appt_type)
    return [
        (day + timedelta(minutes=15 * (t * seed_slots_per_type + i))).strftime("%Y-%m-%dT%H:%M")
        for i in range(seed_slots_per_type)
    ]
