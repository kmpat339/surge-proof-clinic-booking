"""Calls to the booking API, the way a real browser or app makes them.

- Every hold carries a fresh Idempotency-Key (one per click).
- A timeout, connection error or 5xx is retried with the SAME key, after an
  exponential backoff with jitter. That is what checks a retry never books twice
  (E5), and it is how real clients behave during a rush.
- 409 (slot taken / patient already has a hold), 410 (hold expired) and 404 are
  normal answers in a rush, not errors: Locust counts them as successes so its
  error rate means "the system failed", and the outcome goes in the history log.
- One history line per logical operation, retries included (clinic/history.py).
"""

import json
import random
import time

# answers that end an operation; everything else (0 = no response, 5xx, 429) is retried
FINAL = {200, 201, 404, 409, 410}

# one Locust row per route, never per clinic or slot
NAME_LIST = "GET /clinics/[clinic]/slots"
NAME_HOLD = "POST /holds"
NAME_CONFIRM = "POST /holds/confirm"
NAME_RELEASE = "POST /holds/release"


def _outcome(op, status, body):
    """held / booked / released / listed on success, else the API's error code."""
    if status in (200, 201):
        return {"list": "listed", "hold": "held", "confirm": "booked", "release": "released"}[op]
    if isinstance(body, dict) and body.get("error"):
        return body["error"]  # slot_taken, patient_has_hold, hold_expired, slot_not_found, internal
    return "no_response" if status == 0 else f"http_{status}"


def call(user, op, method, path, name, payload=None, key=None, fields=None):
    """Make one operation, with retries. Returns (status, parsed JSON body or None)."""
    cfg, history = user.cfg, user.history
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key
    data = json.dumps(payload) if payload is not None else None

    t_start = time.time()
    attempts, status, body = 0, 0, None
    while True:
        attempts += 1
        with user.client.request(method, path, name=name, data=data, headers=headers, catch_response=True) as r:
            status = r.status_code or 0
            try:
                body = r.json() if r.text else None
            except ValueError:
                body = None
            if status in FINAL:
                r.success()
            elif status == 400:
                r.failure(f"400 bad request: {r.text[:200]}")  # a bug in the test or the API: never retried
            else:
                r.failure(f"{status or 'no response'}: {(r.error or r.text or '')!s:.200}")
        if status in FINAL or status == 400 or attempts > cfg.max_retries:
            break
        # back off before retrying with the same key, so a crowd of retries spreads out
        delay = min(cfg.backoff_max, cfg.backoff_base * (2 ** (attempts - 1)))
        time.sleep(delay * random.uniform(0.5, 1.5))

    history.record(
        op=op, t_start=round(t_start, 6), t_end=round(time.time(), 6), status=status,
        outcome=_outcome(op, status, body), attempts=attempts, key=key, **(fields or {}),
    )
    return status, body


def list_open(user, clinic, appt_type):
    status, body = call(user, "list", "GET", f"/clinics/{clinic}/slots?type={appt_type}", NAME_LIST,
                        fields={"clinic": clinic, "type": appt_type})
    return body if status == 200 and isinstance(body, list) else []


def hold(user, clinic, slot, patient, key):
    status, body = call(user, "hold", "POST", "/holds", NAME_HOLD,
                        payload={"clinic_id": clinic, "slot_id": slot, "patient_id": patient}, key=key,
                        fields={"clinic": clinic, "slot": slot, "patient": patient})
    return body if status == 201 else None, status, body


def confirm(user, receipt):
    status, body = call(user, "confirm", "POST", "/holds/confirm", NAME_CONFIRM, payload=receipt,
                        fields={"clinic": receipt["clinic_id"], "slot": receipt["slot_id"], "patient": receipt["patient_id"]})
    return status, body


def release(user, receipt):
    status, body = call(user, "release", "POST", "/holds/release", NAME_RELEASE, payload=receipt,
                        fields={"clinic": receipt["clinic_id"], "slot": receipt["slot_id"], "patient": receipt["patient_id"]})
    return status, body
