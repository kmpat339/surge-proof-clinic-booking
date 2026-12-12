"""Calls to the booking API, the way a real browser or app makes them.

- Every hold carries a fresh Idempotency-Key (one per click).
- A timeout, connection error or 5xx is retried with the SAME key, after an
  exponential backoff with jitter. That is what checks a retry never books twice
  (E5), and it is how real clients behave during a rush.
- 409 (slot taken / patient already has a hold), 410 (hold expired) and 404 are
  normal answers in a rush, not errors: Locust counts them as successes so its
  error rate means "the system failed", and the outcome goes in the history log.
- One history line per logical operation, retries included, in the team's shared
  format (raft/history: the same lines the Raft load generator writes, so raftcheck,
  Porcupine and the DynamoDB check script read Locust runs too). See clinic/history.py.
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

# the API's error codes -> raft/history outcomes
_ERRORS = {
    "slot_taken": "slot_taken",
    "patient_has_hold": "patient_has_hold",
    "hold_expired": "hold_expired",
    "slot_not_found": "not_found",
}


def outcome(status, body):
    """The raft/history outcome of a final answer.

    ok | slot_taken | patient_has_hold | not_found | hold_expired | busy | unknown | error.
    unknown = no definite answer (timeout, no response, 5xx): the operation may or may
    not have taken effect, so a checker must allow both. busy = shed under overload
    (429): definitely no effect.
    """
    if status in (200, 201):
        return "ok"
    if isinstance(body, dict) and body.get("error") in _ERRORS:
        return _ERRORS[body["error"]]
    if status == 404:
        return "not_found"
    if status == 410:
        return "hold_expired"
    if status == 429:
        return "busy"
    if status == 0 or status >= 500:
        return "unknown"
    return "error"


def to_ns(rfc3339):
    """RFC 3339 time (as Go writes it, up to 9 fractional digits) -> unix nanoseconds; 0 if unreadable."""
    if not isinstance(rfc3339, str) or len(rfc3339) < 20:
        return 0
    try:
        from datetime import datetime

        main, frac = rfc3339[:19], rfc3339[19:]
        tz = ""
        for i, ch in enumerate(frac):
            if ch in "Z+-":
                frac, tz = frac[:i], frac[i:]
                break
        digits = frac.lstrip(".")
        secs = int(datetime.fromisoformat(main + (tz.replace("Z", "+00:00") or "+00:00")).timestamp())
        return secs * 1_000_000_000 + int((digits + "000000000")[:9] or 0)
    except ValueError:
        return 0


def call(user, op, method, path, name, payload=None, key=None, fields=None, extra=None):
    """Make one operation, with retries; write its history line. Returns (status, JSON body or None).

    extra(status, body) may add fields to the history line once the answer is known.
    """
    cfg, history = user.cfg, user.history
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key
    # an admitted waiting room patient sends its ticket with every request
    ticket = getattr(user, "ticket", None)
    if ticket:
        headers["X-ticket"] = ticket
    data = json.dumps(payload) if payload is not None else None

    start = time.time_ns()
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
                r.failure(f"400 bad request: {(r.text or '')[:200]}")  # a bug in the test or the API: never retried
            else:
                r.failure(f"{status or 'no response'}: {(r.error or r.text or '')!s:.200}")
        if status in FINAL or status == 400 or attempts > cfg.max_retries:
            break
        # back off before retrying with the same key, so a crowd of retries spreads out
        delay = min(cfg.backoff_max, cfg.backoff_base * (2 ** (attempts - 1)))
        time.sleep(delay * random.uniform(0.5, 1.5))

    line = {"client": user.client_id, "op": op, **(fields or {}), "start": start, "end": time.time_ns(),
            "outcome": outcome(status, body), "attempts": attempts, "status": status}
    if key:
        line["key"] = key
    if extra:
        line.update(extra(status, body))
    history.record(**line)
    return status, body


def list_open(user, clinic, appt_type):
    def extra(status, body):
        if user.cfg.history_list_open and status == 200 and isinstance(body, list):
            return {"open": [s.get("slot_id") for s in body]}
        return {}

    status, body = call(user, "list", "GET", f"/clinics/{clinic}/slots?type={appt_type}", NAME_LIST,
                        fields={"clinic": clinic, "slot": "", "type": appt_type}, extra=extra)
    return body if status == 200 and isinstance(body, list) else []


def hold(user, clinic, slot, patient, key):
    def extra(status, body):
        # the receipt's expiry: Raft/DynamoDB checks use it to decide whether a later confirm was legal
        return {"expires_at": to_ns(body.get("expires_at"))} if status == 201 and isinstance(body, dict) else {}

    status, body = call(user, "hold", "POST", "/holds", NAME_HOLD,
                        payload={"clinic_id": clinic, "slot_id": slot, "patient_id": patient}, key=key,
                        fields={"clinic": clinic, "slot": slot, "patient": patient}, extra=extra)
    return body if status == 201 else None, status, body


def _receipt_fields(receipt):
    return {"clinic": receipt["clinic_id"], "slot": receipt["slot_id"], "patient": receipt["patient_id"],
            "expires_at": to_ns(receipt.get("expires_at"))}


def confirm(user, receipt):
    return call(user, "confirm", "POST", "/holds/confirm", NAME_CONFIRM, payload=receipt,
                fields=_receipt_fields(receipt))


def release(user, receipt):
    return call(user, "release", "POST", "/holds/release", NAME_RELEASE, payload=receipt,
                fields=_receipt_fields(receipt))
