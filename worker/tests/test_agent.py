"""The agent's side of the Runtime interface, with no coordinator connected."""

import asyncio
import logging

from orch_worker.agent import Agent, Config
from orch_worker.runtimes import Outcome


class RecordingRuntime:
    def __init__(self):
        self.calls = []

    async def run(self, job_id, attempt, spec, on_started):
        self.calls.append((job_id, attempt))
        await on_started(False)
        return Outcome(exit_code=0, run_ms=5)


def test_runtime_gets_the_attempt_and_the_result_carries_the_same_one():
    runtime = RecordingRuntime()
    config = Config(url="ws://unused", token="t", node_id="n", slots=1, capabilities={})
    agent = Agent(config, runtime)

    async def scenario():
        await agent._run_job(("job-1", 7), {"command": ["true"]})

    asyncio.run(scenario())
    assert runtime.calls == [("job-1", 7)]
    # With no connection the result is kept for replay after the next welcome.
    assert agent.unsent == [{"job_id": "job-1", "attempt": 7, "exit_code": 0, "run_ms": 5}]


def test_the_command_is_never_logged(caplog):
    """It can hold the job's code and data, and the worker may be someone else's machine."""
    caplog.set_level(logging.DEBUG)
    agent = Agent(Config(url="ws://unused", token="t", node_id="n", slots=1, capabilities={}),
                  RecordingRuntime())
    spec = {"image": "alpine:3.20", "command": ["python", "-c", "print('private-marker')"]}
    asyncio.run(agent._run_job(("job-1", 1), spec))
    assert "alpine:3.20" in caplog.text and "private-marker" not in caplog.text
