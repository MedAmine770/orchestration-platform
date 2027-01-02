"""A worker that keeps its connection but never reports a result can't hold a job
past max_runtime_s plus the grace period, even across a coordinator restart."""

import asyncio
import signal
import time

import pytest

from conftest import CoordinatorProcess
from test_job_lifecycle import http, msg, submit, worker
from test_worker_agent import TERMINAL, python, wait_for_state
from test_worker_agent import submit as submit_now
from test_worker_connection import eventually, recv_json

GRACE_S = 3


@pytest.fixture
def coordinator(tmp_path):
    process = CoordinatorProcess(tmp_path, ("--run-grace-s", str(GRACE_S),
                                            "--ack-timeout-ms", "10000"))
    process.start()
    yield process
    process.stop()


async def next_of(ws, type_: str) -> dict:
    while True:
        message = await asyncio.wait_for(recv_json(ws), 15)
        if message["type"] == type_:
            return message["body"]


def test_a_silent_job_is_cancelled_frees_its_slot_and_its_late_result_is_refused(coordinator):
    async def scenario():
        ws = await worker(coordinator, "silent")

        async def heartbeats():
            while True:
                await ws.send(msg("heartbeat", running=1, cpu_percent=1, mem_free_mb=1000))
                await asyncio.sleep(0.5)

        beating = asyncio.create_task(heartbeats())
        spec = {"image": "alpine:3.20", "command": ["true"], "max_runtime_s": 1}
        job_id = await submit(coordinator, spec)
        waiting = await submit(coordinator, spec)
        await next_of(ws, "assign")
        ref = {"job_id": job_id, "attempt": 1}
        await ws.send(msg("ack", **ref))
        await ws.send(msg("started", **ref, image_pulled=False))
        start = time.monotonic()
        assert await next_of(ws, "cancel") == ref
        took = time.monotonic() - start
        # The one slot is free again: the next job arrives.
        assert (await next_of(ws, "assign"))["job_id"] == waiting
        await ws.send(msg("finished", **ref, exit_code=0, run_ms=5))
        await asyncio.sleep(0.3)
        beating.cancel()
        await ws.close()
        return job_id, took

    job_id, took = asyncio.run(scenario())
    assert 1 + GRACE_S - 0.5 <= took <= 1 + GRACE_S + 5
    job = http(coordinator, "GET", f"/v1/jobs/{job_id}")[1]
    assert (job["state"], job["reason"], job["attempt"]) == ("failed", "run deadline exceeded", 1)
    assert job["exit_code"] is None


def test_a_stopped_worker_cannot_hold_a_job_across_a_restart(coordinator, start_worker):
    frozen = start_worker("w1")
    job_id = submit_now(coordinator, python("import time; time.sleep(60)", max_runtime_s=1))
    wait_for_state(coordinator, job_id, {"running"})
    frozen.send_signal(signal.SIGSTOP)  # so it can't enforce the limit itself
    coordinator.kill()
    time.sleep(1 + GRACE_S)
    coordinator.start()
    job = wait_for_state(coordinator, job_id, TERMINAL, timeout=5)
    assert (job["state"], job["reason"]) == ("failed", "run deadline exceeded")


def test_an_honest_job_that_uses_all_its_time_keeps_its_own_outcome(coordinator, start_worker):
    start_worker("w1")
    job_id = submit_now(coordinator, python("import time; time.sleep(30)", max_runtime_s=2))
    job = wait_for_state(coordinator, job_id, TERMINAL)
    assert job["state"] == "failed" and "max_runtime_s" in job["reason"]
    eventually(lambda: http(coordinator, "GET", "/v1/nodes")[1]["nodes"][0]["running"] == 0)
