# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License
import sys
from typing import Sequence

import psutil

_TIMEOUT_SECONDS = 25 * 60
_SHUTDOWN_GRACE_SECONDS = 30


def _terminate_process_tree(process: psutil.Process) -> None:
    try:
        processes = [*process.children(recursive=True), process]
    except psutil.NoSuchProcess:
        return
    for target in processes:
        try:
            target.terminate()
        except psutil.NoSuchProcess:
            pass
    _, alive = psutil.wait_procs(processes, timeout=_SHUTDOWN_GRACE_SECONDS)
    for target in alive:
        try:
            target.kill()
        except psutil.NoSuchProcess:
            pass
    _, alive = psutil.wait_procs(alive, timeout=_SHUTDOWN_GRACE_SECONDS)
    if alive:
        raise RuntimeError(f"Unable to stop test processes: {[target.pid for target in alive]}")


def run(command: Sequence[str], timeout: float = _TIMEOUT_SECONDS) -> int:
    process = psutil.Popen(list(command))
    try:
        return process.wait(timeout=timeout)
    except psutil.TimeoutExpired:
        print(f"Tests exceeded the {timeout:g}-second process timeout.", file=sys.stderr, flush=True)
        return 124
    finally:
        if process.is_running():
            _terminate_process_tree(process)


if __name__ == "__main__":
    raise SystemExit(run([sys.executable, "-m", "pytest", *sys.argv[1:]]))
