"""A port that fails to accept a connection must go on to accept later ones.

Don't run these against a UBSan build (debug-asan). Its check of virtual calls needs
to open a pipe, so with no file descriptor left it reports valid objects as invalid.
CI runs them against the TSan build, which has no such check."""

import contextlib
import socket
import urllib.request

import pytest

from conftest import CoordinatorProcess
from test_worker_agent import TERMINAL, python, submit, wait_for_state
from test_worker_connection import eventually


@pytest.fixture
def coordinator(tmp_path):
    """Allowed few open files, so that a test can use them up."""
    limited = tmp_path / "coordinator-with-few-files"
    process = CoordinatorProcess(tmp_path)
    limited.write_text(f'#!/bin/sh\nulimit -n 40\nexec "{process.binary.resolve()}" "$@"\n')
    limited.chmod(0o755)
    process.binary = limited
    process.start()
    yield process
    process.stop()


@pytest.fixture
def admin_coordinator(coordinator, tmp_path):
    coordinator.stop()
    coordinator.extra_args = ("--admin-port", "0")
    coordinator.start()
    return coordinator


def use_up_files(coordinator, port: int) -> None:
    """Fails at least one accept on `port`, then lets every connection go."""
    failures = coordinator.log_path.read_text().count("accept failed")
    with contextlib.ExitStack() as held:
        for _ in range(60):
            held.enter_context(socket.create_connection(("127.0.0.1", port), timeout=5))
        eventually(lambda: coordinator.log_path.read_text().count("accept failed") > failures)


def test_jobs_still_run_after_the_coordinator_ran_out_of_files(coordinator, start_worker):
    use_up_files(coordinator, coordinator.port)
    start_worker("w1")
    job_id = submit(coordinator, python("pass"))
    assert wait_for_state(coordinator, job_id, TERMINAL, timeout=20)["state"] == "succeeded"


def test_the_admin_port_recovers_too(admin_coordinator):
    use_up_files(admin_coordinator, admin_coordinator.admin_port)

    def answers():
        with contextlib.suppress(OSError):
            url = f"http://127.0.0.1:{admin_coordinator.admin_port}/v1/jobs"
            with urllib.request.urlopen(url, timeout=2) as response:
                return response.status == 200

    eventually(answers, timeout=15)
