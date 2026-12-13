"""Shared Locust suite for the clinic booking experiments (E1-E6).

Users
  Patient  the booking flow from the proposal: 70% browse open slots, 15% hold,
           10% confirm, 5% release (MIX=70,15,10,5). A patient without a hold browses
           or holds (70:15); with a hold it confirms or releases (10:5), so in steady
           state the mix is exactly MIX, and a hold lost to a 409 sends it back to
           browsing, as in a real rush. After a booking it becomes a new patient.
           Holds carry a fresh Idempotency-Key and are retried with the same key.
  Browser  browse only (E3: read load on the slot list and its cache).

Pick them on the command line (run.sh --class), e.g. "Patient" or "Patient Browser".
Load shape: SHAPE=step|spike|ramp (clinic/shapes.py). Everything else: clinic/config.py,
and README.md for the full list.
"""

import itertools
import os
import random
import uuid
import time

from locust import FastHttpUser, between, events, task

from clinic import api, config, shapes
from clinic.history import History

CFG = config.load()


def _mix():
    """MIX=browse,hold,confirm,release weights (default the proposal's 70,15,10,5)."""
    try:
        w = [float(x) for x in os.environ.get("MIX", "70,15,10,5").split(",")]
        if len(w) == 4 and all(x >= 0 for x in w) and w[0] + w[1] > 0 and w[2] + w[3] > 0:
            return w
    except ValueError:
        pass
    raise SystemExit("MIX must be four weights browse,hold,confirm,release, e.g. 70,15,10,5")


BROWSE, HOLD, CONFIRM, RELEASE = _mix()
HISTORY = History(CFG.history_dir)  # one file per worker process


@events.test_stop.add_listener
def _flush_history(**_):
    HISTORY.flush()


@events.quitting.add_listener
def _close_history(**_):
    HISTORY.close()


def pick_clinic_and_type():
    if CFG.workload == "concentrated":
        return "clinic-1", CFG.seed_types[0]  # one vaccine at one clinic: the 2021 rush
    return f"clinic-{random.randint(1, CFG.seed_clinics)}", random.choice(CFG.seed_types)


# history "client" numbers: unique across Locust processes (pid in the high digits),
# one per simulated user, so Porcupine can order each client's operations
_clients = itertools.count(1)


def next_client_id():
    return os.getpid() * 1_000_000 + next(_clients)


class _Base(FastHttpUser):
    abstract = True
    # think time between actions; THINK_MIN=0 THINK_MAX=0 for maximum throughput (E1)
    wait_time = between(CFG.think_min, CFG.think_max)
    network_timeout = CFG.request_timeout
    connection_timeout = CFG.request_timeout
    cfg = CFG
    history = HISTORY

    def on_start(self):
        self.client_id = next_client_id()


class Patient(_Base):
    def on_start(self):
        super().on_start()
        self.new_patient()

    def new_patient(self):
        self.patient = f"p-{uuid.uuid4().hex[:12]}"
        self.receipt = None  # the live hold, if any
        self.seen = []  # slots from the last list: (clinic, type, [slot ids])

    @task
    def act(self):
        if self.receipt:
            # holding a slot: confirm or release it (10:5)
            if random.random() < CONFIRM / (CONFIRM + RELEASE):
                self.confirm()
            else:
                self.release()
        elif CFG.skip_browse or (self.seen and random.random() < HOLD / (BROWSE + HOLD)):
            self.hold()  # 15 in 85 of the actions without a hold (all of them with SKIP_BROWSE=1)
        else:
            self.browse()

    def browse(self):
        clinic, appt_type = pick_clinic_and_type()
        slots = api.list_open(self, clinic, appt_type)
        self.seen = (clinic, appt_type, [s["slot_id"] for s in slots])

    def hold(self):
        if CFG.skip_browse:
            # E2 "holds only": no list first, click any seeded slot of the rushed clinic and type
            clinic, appt_type = pick_clinic_and_type()
            ids = config.seed_slot_ids(CFG.seed_slots_per_type, appt_type, CFG.seed_types)
        else:
            clinic, appt_type, ids = self.seen
        if not ids:
            # nothing open (a concentrated rush): click a slot that was open a moment ago,
            # which keeps the contention on the store instead of the run going quiet
            ids = config.seed_slot_ids(CFG.seed_slots_per_type, appt_type, CFG.seed_types)
        slot = random.choice(ids)
        receipt, _, _ = api.hold(self, clinic, slot, self.patient, key=f"k-{uuid.uuid4().hex}")
        if receipt:
            self.receipt = receipt

    def confirm(self):
        status, _ = api.confirm(self, self.receipt)
        if status == 200:
            self.new_patient()  # booked: the next request comes from a new patient
        elif status >= 400:
            self.receipt = None  # expired, not ours any more, or failed after retries

    def release(self):
        api.release(self, self.receipt)
        self.receipt = None


class Browser(_Base):
    @task
    def browse(self):
        clinic, appt_type = pick_clinic_and_type()
        api.list_open(self, clinic, appt_type)


class WaitingPatient(Patient):
    """
    for e4. joins the waiting room and waits until admitted. then books like a patient
    """
    def new_patient(self):
        super().new_patient()
        # every new patient starts outside the line
        self.ticket = None

    def browse(self):
        # a new patient waits in line before its first action
        if self.ticket is None:
            self.wait_in_line()
        super().browse()

    def wait_in_line(self):
        joined = time.time()

        # join the line. if service is too busy to answer try again
        while self.ticket is None:
            r = self.client.post("/join", name="POST /join")
            if r.status_code == 201:
                self.ticket = r.json()["ticket"]
            else:
                time.sleep(1)

        # check every 2 s until admitted. a failed check jsut means not yet
        while True:
            time.sleep(2)
            r = self.client.get(f"/status?ticket={self.ticket}", name="GET /status")
            if r.status_code == 200 and r.json()["admitted"]:
                break

        # record the wait as a row in the locust stats
        self.environment.events.request.fire(
            request_type="WAIT",
            name="time in waiting room",
            response_time=(time.time() - joined) * 1000,
            response_length=0,
            exception=None,
            context={},
        )

# The load shape, if any. Locust uses the one LoadTestShape class defined in this file.
_shape = shapes.pick(os.environ.get("SHAPE", ""))
if _shape is not None:

    class Shape(_shape):
        pass
