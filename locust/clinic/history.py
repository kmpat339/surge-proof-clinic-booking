"""The per-request history log: one JSON line per booking operation.

The format is the team's shared one, raft/history (Nishit's): the Raft load generator
writes the same lines, so raftcheck, the Porcupine linearizability check (E6) and the
DynamoDB check script (E2, E5) read every run the same way. Locust's own CSVs only
have aggregates.

    {"client": 2584710000003, "op": "hold", "clinic": "clinic-3", "slot": "2026-12-14T09:00",
     "patient": "p-3f2a...", "key": "k-91c0...", "start": 1796938336694826000,
     "end": 1796938336697027000, "outcome": "ok", "expires_at": 1796938636694000000,
     "attempts": 1, "status": 201, "worker": "host-258067"}

start/end: unix nanoseconds as the client saw them. outcome: ok | slot_taken |
patient_has_hold | not_found | hold_expired | unknown (no definite answer: may or may not
have taken effect) | busy | error. status and worker are extra fields (the HTTP status
and the Locust process); Go's JSON decoding ignores them.

Each worker process writes its own file, so there is no locking between processes:
    <HISTORY_DIR>/history-<host>-<pid>.jsonl
The file is opened on first use in each process: with --processes, Locust loads the
locustfile once and then forks workers, and a file opened before the fork would be
shared by all of them under the parent's name.
"""

import json
import os
import socket
import threading


class History:
    def __init__(self, directory):
        self.directory = directory
        self._lock = threading.Lock()
        self._buf = []
        self._file = None
        self._pid = None  # the process that opened _file

    @property
    def enabled(self):
        return bool(self.directory)

    @property
    def worker(self):
        return f"{socket.gethostname()}-{os.getpid()}"

    def _open_locked(self):
        """Open this process's own file (again, if we are a freshly forked worker)."""
        if self._pid != os.getpid():
            self._file, self._buf, self._pid = None, [], os.getpid()  # never write the parent's file
            os.makedirs(self.directory, exist_ok=True)
            self._file = open(os.path.join(self.directory, f"history-{self.worker}.jsonl"), "a", encoding="utf-8")

    def record(self, **fields):
        if not self.directory:
            return
        fields["worker"] = self.worker
        line = json.dumps(fields, separators=(",", ":"))
        with self._lock:
            self._open_locked()
            self._buf.append(line)
            if len(self._buf) >= 500:  # write in batches; one write per request would slow the client
                self._flush_locked()

    def flush(self):
        with self._lock:
            self._flush_locked()

    def _flush_locked(self):
        if self._file and self._buf and self._pid == os.getpid():
            self._file.write("\n".join(self._buf) + "\n")
            self._file.flush()
            self._buf.clear()

    def close(self):
        self.flush()
        if self._file and self._pid == os.getpid():
            self._file.close()
        self._file = None
