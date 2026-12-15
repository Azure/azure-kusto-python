# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License
import sys
import time
from unittest.mock import Mock, patch

import psutil
import pytest

from run_tests import run


@pytest.mark.parametrize("exit_code", [0, 3])
def test_runner_preserves_exit_code(exit_code):
    assert run([sys.executable, "-c", f"raise SystemExit({exit_code})"], timeout=10) == exit_code


def test_timeout_terminates_test_process_and_worker(tmp_path, capsys):
    pid_file = tmp_path / "worker.pid"
    code = (
        "import pathlib, subprocess, sys, time; "
        "worker = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)']); "
        f"pid_file = pathlib.Path({str(pid_file)!r}); "
        "pid_file.with_suffix('.tmp').write_text(str(worker.pid)); "
        "pid_file.with_suffix('.tmp').replace(pid_file); "
        "time.sleep(60)"
    )
    process = psutil.Popen([sys.executable, "-c", code])
    owned_processes: list[psutil.Process] = [process]
    try:
        deadline = time.monotonic() + 10
        while not pid_file.exists():
            assert process.is_running(), "Test process exited before starting its worker."
            assert time.monotonic() < deadline, "Test process did not start its worker."
            time.sleep(0.01)
        worker = psutil.Process(int(pid_file.read_text()))
        owned_processes.insert(0, worker)

        with patch("run_tests.psutil.Popen", return_value=process):
            assert run([sys.executable], timeout=0.1) == 124

        assert not process.is_running()
        assert not worker.is_running()
        assert "process timeout" in capsys.readouterr().err
    finally:
        for target in owned_processes:
            try:
                target.kill()
                target.wait(timeout=5)
            except psutil.NoSuchProcess:
                pass


def test_timeout_force_kills_unresponsive_workers(capsys):
    process = Mock()
    worker = Mock()
    process.wait.side_effect = psutil.TimeoutExpired(1)
    process.children.return_value = [worker]
    with (
        patch("run_tests.psutil.Popen", return_value=process),
        patch("run_tests.psutil.wait_procs", side_effect=[([process], [worker]), ([worker], [])]),
    ):
        assert run(["pytest"], timeout=1) == 124

    process.terminate.assert_called_once()
    worker.terminate.assert_called_once()
    worker.kill.assert_called_once()
    assert "process timeout" in capsys.readouterr().err
