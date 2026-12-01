"""Count scheduler scans and Python-to-native idle reports on a drained Decode role.

Run once per revision from that source checkout with PYTHONPATH=$PWD/python.
The loop uses the real RustServer.drain, Scheduler._pd_drain_scheduler_idle,
Scheduler.is_fully_idle, and Scheduler.request_lists. The ring and KV manager
are in-process stand-ins. Counts cover Python call sites, not GPU timing.
"""
import json
import os
import subprocess
import sys
import threading
from collections import Counter
from types import SimpleNamespace

from sglang.srt.disaggregation.mode import DisaggregationMode
from sglang.srt.managers.scheduler import Scheduler
from sglang.srt.managers.scheduler_components.request_list import ListKind
from sglang.srt.runtime_context import get_context
from sglang.srt.rust_server.server import DRAIN_DRAINING, RustServer

revision, poll_api = sys.argv[1:]
assert subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip() == revision
assert poll_api in {"state-bits", "previous-idle"}
os.sched_setaffinity(0, {min(os.sched_getaffinity(0))})

counts = Counter()


class EmptyNativeRing:
    idle = False

    def recv_requests_with_drain_state(self, limit):
        return [], DRAIN_DRAINING if poll_api == "state-bits" else self.idle

    def recv_requests_with_idle_report(self, limit):
        return [], self.idle

    def report_scheduler_idle(self, value):
        counts["report_scheduler_idle"] += 1
        self.idle = value


def has_pending():
    counts["has_pending"] += 1
    return False


scheduler = Scheduler.__new__(Scheduler)
scheduler.disaggregation_mode = DisaggregationMode.DECODE
scheduler.running_batch = SimpleNamespace(is_empty=lambda: False)
scheduler.last_batch = None
scheduler.enable_overlap = False
scheduler.waiting_queue = []
scheduler.grammar_manager = SimpleNamespace(grammar_queue=[])
scheduler.chunked_reqs = []
scheduler.prefill_launched_reqs = []
scheduler.running_reqs = []
scheduler.disagg_prefill_bootstrap_queue = None
scheduler.disagg_prefill_transfer_queue = []
scheduler.dllm_config = None
scheduler.disagg_decode_prealloc_queue = SimpleNamespace(
    request_lists=lambda: {ListKind.PD_PREALLOC: []},
    kv_manager=SimpleNamespace(is_shutdown_quiescent=lambda: True),
)
scheduler.disagg_decode_transfer_queue = None
scheduler.hisparse_coordinator = None
scheduler.uocr_runtime = None
scheduler.deferred_responses = None
scheduler.decode_offload_manager = None
scheduler.request_receiver = SimpleNamespace(has_pending=has_pending)
scheduler.enable_hierarchical_cache = False
scheduler.enable_lmcache = False
scheduler.enable_unified_cache_external_linker = False
real_lists = scheduler.request_lists


def counted_lists():
    counts["request_lists"] += 1
    return real_lists()


scheduler.request_lists = counted_lists
native = EmptyNativeRing()
frontend = RustServer.__new__(RustServer)
frontend.server = native
frontend._scheduler_loop_started = threading.Event()
frontend._scheduler_idle = scheduler._pd_drain_scheduler_idle
frontend._broadcasts_shutdown = False
iterations = 10000
new = poll_api == "previous-idle"
report = {}


def poll(name, times, scans, sends):
    counts.clear()
    for _ in range(times):
        assert frontend.drain(256) == []
    row = {key: counts[key] for key in ["request_lists", "has_pending", "report_scheduler_idle"]}
    assert row == {
        "request_lists": scans, "has_pending": scans, "report_scheduler_idle": sends
    }, (name, row)
    report[name] = {"polls": times, **row}


with get_context().override_server_args():
    poll("active_decode", iterations, 0 if new else iterations, 0 if new else iterations)
    scheduler.running_batch = SimpleNamespace(is_empty=lambda: True)
    poll("idle_decode", iterations, iterations, 1 if new else iterations)
    native.idle = False  # Work accepted after the last report invalidated it.
    poll("rust_invalidated_idle", 1, 1, 1)

print(json.dumps({"revision": revision, "poll_api": poll_api, "phases": report}, sort_keys=True))
