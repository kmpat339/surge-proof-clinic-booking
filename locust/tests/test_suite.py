"""Unit tests for the suite's logic (no booking service needed):
python -m unittest discover -s tests   (from locust/)"""

import csv
import json
import os
import tempfile
import unittest
from unittest import mock

from clinic import api, config, shapes
from clinic.history import History


class SeedSlots(unittest.TestCase):
    def test_matches_the_services_demo_seed(self):
        # src/api/main.go demoSlots: 9:00 on Dec 14 2026, every 15 min, flu-shot after covid's block
        self.assertEqual(config.seed_slot_ids(8, "covid-vaccine")[:2], ["2026-12-14T09:00", "2026-12-14T09:15"])
        self.assertEqual(config.seed_slot_ids(8, "flu-shot")[0], "2026-12-14T11:00")
        self.assertEqual(len(config.seed_slot_ids(10, "flu-shot")), 10)


class Outcomes(unittest.TestCase):
    def test_success_and_error_names(self):
        self.assertEqual(api._outcome("hold", 201, {}), "held")
        self.assertEqual(api._outcome("confirm", 200, {"status": "booked"}), "booked")
        self.assertEqual(api._outcome("hold", 409, {"error": "slot_taken"}), "slot_taken")
        self.assertEqual(api._outcome("confirm", 410, {"error": "hold_expired"}), "hold_expired")
        self.assertEqual(api._outcome("hold", 0, None), "no_response")
        self.assertEqual(api._outcome("hold", 503, None), "http_503")


class FakeResponse:
    def __init__(self, status, body=None):
        self.status_code, self.text, self.error = status, json.dumps(body) if body is not None else "", None
        self.result = None

    def json(self):
        return json.loads(self.text)

    def success(self):
        self.result = "ok"

    def failure(self, msg):
        self.result = msg

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class FakeUser:
    """Answers each request from a script of (status, body)."""

    def __init__(self, script, history):
        self.script, self.sent, self.history = list(script), [], history
        self.cfg = config.Config(3, 8, "spread", 0, 0, 3, 0.001, 0.002, 5, "", "")
        self.client = self

    def request(self, method, path, name, data, headers, catch_response):
        self.sent.append((method, path, headers.get("Idempotency-Key"), data))
        return FakeResponse(*self.script.pop(0))


class Retries(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.history = History(self.dir)

    def lines(self):
        self.history.flush()
        (path,) = [os.path.join(self.dir, f) for f in os.listdir(self.dir)]
        return [json.loads(l) for l in open(path)]

    def test_timeouts_and_5xx_are_retried_with_the_same_key(self):
        receipt = {"clinic_id": "clinic-1", "slot_id": "s", "patient_id": "p", "expires_at": "x"}
        u = FakeUser([(0, None), (503, None), (201, receipt)], self.history)
        got, status, _ = api.hold(u, "clinic-1", "s", "p", key="k-1")
        self.assertEqual((got, status), (receipt, 201))
        self.assertEqual({k for _, _, k, _ in u.sent}, {"k-1"}, "every retry must reuse the key")
        (line,) = self.lines()
        self.assertEqual((line["op"], line["outcome"], line["attempts"], line["key"]), ("hold", "held", 3, "k-1"))
        self.assertLessEqual(line["t_start"], line["t_end"])

    def test_409_is_an_answer_not_an_error(self):
        u = FakeUser([(409, {"error": "slot_taken"})], self.history)
        self.assertEqual(api.hold(u, "clinic-1", "s", "p", key="k")[1], 409)
        self.assertEqual(len(u.sent), 1, "a 409 must not be retried")
        self.assertEqual(self.lines()[0]["outcome"], "slot_taken")

    def test_gives_up_after_max_retries(self):
        u = FakeUser([(503, None)] * 4, self.history)
        self.assertEqual(api.hold(u, "c", "s", "p", key="k")[1], 503)
        self.assertEqual(len(u.sent), 4)  # first try + 3 retries
        self.assertEqual(self.lines()[0]["outcome"], "http_503")

    def test_400_is_never_retried(self):
        u = FakeUser([(400, {"error": "bad"})], self.history)
        api.hold(u, "c", "s", "p", key="k")
        self.assertEqual(len(u.sent), 1)


class FakeTotal:
    def __init__(self, rps, fail, p95):
        self.current_rps, self.current_fail_per_sec, self.p95 = rps, fail, p95

    def get_current_response_time_percentile(self, q):
        return {0.5: self.p95 / 3, 0.95: self.p95, 0.99: self.p95 * 2}[q]


class StepShapeTest(unittest.TestCase):
    def test_steps_then_stops_when_p95_breaks_the_slo(self):
        d = tempfile.mkdtemp()
        env = {"RESULTS_DIR": d, "STEP_START": "10", "STEP_ADD": "10", "STEP_SECONDS": "60", "STEP_MAX": "100"}
        with mock.patch.dict(os.environ, env):
            s = shapes.StepShape()
        s.runner = mock.Mock()
        clock = {"t": 0}
        s.get_run_time = lambda: clock["t"]

        s.runner.stats.total = FakeTotal(rps=100, fail=0, p95=120)
        self.assertEqual(s.tick()[0], 10)
        clock["t"] = 61
        self.assertEqual(s.tick()[0], 20)  # step 1 met the SLO, so step 2 starts
        s.runner.stats.total = FakeTotal(rps=180, fail=0.5, p95=700)  # step 2 too slow
        clock["t"] = 121
        self.assertIsNone(s.tick(), "a step over the SLO must stop the test")

        summary = json.load(open(os.path.join(d, "summary.json")))
        self.assertEqual(summary["max_sustainable"]["users"], 10)
        self.assertTrue(summary["stopped_by_slo"])
        steps = list(csv.DictReader(open(os.path.join(d, "steps.csv"))))
        self.assertEqual([r["met_slo"] for r in steps], ["True", "False"])
        stages = list(csv.DictReader(open(os.path.join(d, "stages.csv"))))
        self.assertEqual([r["users"] for r in stages], ["10", "20"])


class SpikeShapeTest(unittest.TestCase):
    def test_baseline_spike_fade_end(self):
        env = {"RESULTS_DIR": tempfile.mkdtemp(), "SPIKE_BASE": "20", "SPIKE_PEAK": "300", "SPIKE_AT": "30",
               "SPIKE_HOLD": "60", "SPIKE_FADE": "60"}
        with mock.patch.dict(os.environ, env):
            s = shapes.SpikeShape()
        for t, want in [(0, 20), (45, 300), (100, 20)]:
            s.get_run_time = lambda t=t: t
            self.assertEqual(s.tick()[0], want, f"at {t}s")
        s.get_run_time = lambda: 151
        self.assertIsNone(s.tick())
        self.assertEqual(s.tick.__self__.rate, 100.0, "the crowd arrives in about 3 s")


class PickShape(unittest.TestCase):
    def test_names(self):
        self.assertIsNone(shapes.pick(""))
        self.assertIs(shapes.pick("step"), shapes.StepShape)
        with self.assertRaises(SystemExit):
            shapes.pick("tsunami")


class HistoryPerProcess(unittest.TestCase):
    def test_a_forked_worker_writes_its_own_file(self):
        d = tempfile.mkdtemp()
        h = History(d)
        h.record(op="list")  # parent opens its file
        h.flush()
        pid = os.fork()
        if pid == 0:  # child: like a Locust worker after --processes forks
            h.record(op="hold")
            h.close()
            os._exit(0)
        os.waitpid(pid, 0)
        h.close()
        files = sorted(os.listdir(d))
        self.assertEqual(len(files), 2, files)
        ops = sorted(json.loads(l)["op"] for f in files for l in open(os.path.join(d, f)))
        self.assertEqual(ops, ["hold", "list"])
        for f in files:  # every line in a file names the process that wrote it
            workers = {json.loads(l)["worker"] for l in open(os.path.join(d, f))}
            self.assertEqual(workers, {f[len("history-"):-len(".jsonl")]})
