"""拉起并停掉本仓库的子进程。4222 上已有 nats-server 则复用。"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path

from data.nats.nats_service import find_pids_on_port, is_nats_server_pid

NATS_PORT = 4222
NATS_READY_SEC = 2.0
STOP_TIMEOUT_SEC = 30.0

Log = Callable[[str], None]


def install_stop_on_term() -> None:
    """SIGTERM 走和 Ctrl+C 一样的退出。"""

    def _on_term(_signum: int, _frame: object) -> None:
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, _on_term)


class ManagedProcess:
    def __init__(
        self,
        name: str,
        script: Path,
        *,
        project_root: Path,
        log: Log,
        extra_env: dict[str, str] | None = None,
    ) -> None:
        self.name = name
        self.script = script
        self._project_root = project_root
        self._log = log
        self._extra_env = extra_env or {}
        self._proc: subprocess.Popen[str] | None = None
        self._lock = threading.Lock()

    def is_running(self) -> bool:
        with self._lock:
            proc = self._proc
            return proc is not None and proc.poll() is None

    def start(self) -> None:
        with self._lock:
            proc = self._proc
            if proc is not None and proc.poll() is None:
                self._log(f"{self.name} already running (pid={proc.pid})")
                return
            if not self.script.is_file():
                raise FileNotFoundError(f"script not found: {self.script}")

            env = os.environ.copy()
            env["PYTHONPATH"] = str(self._project_root)
            env.update(self._extra_env)
            cmd = [sys.executable, str(self.script)]
            self._log(f"starting {self.name}: {' '.join(cmd)}")
            proc = subprocess.Popen(
                cmd,
                cwd=str(self._project_root),
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
            )
            self._proc = proc
            threading.Thread(
                target=self._relay_output,
                args=(proc,),
                name=f"{self.name}-output",
                daemon=True,
            ).start()
            self._log(f"{self.name} started (pid={proc.pid})")

    def stop(self, timeout: float = STOP_TIMEOUT_SEC) -> None:
        with self._lock:
            proc = self._proc
            if proc is None or proc.poll() is not None:
                self._proc = None
                return
            pid = proc.pid
            self._log(f"stopping {self.name} (pid={pid})")
            proc.terminate()
            try:
                proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self._log(f"{self.name} did not exit in {timeout}s, killing")
                proc.kill()
                proc.wait()
            self._proc = None
            self._log(f"{self.name} stopped (pid={pid})")

    def _relay_output(self, proc: subprocess.Popen[str]) -> None:
        if proc.stdout is None:
            return
        prefix = f"[{self.name}] "
        try:
            for line in proc.stdout:
                print(f"{prefix}{line}", end="", flush=True)
        except Exception:
            pass


def ensure_nats(nats: ManagedProcess, log: Log, port: int = NATS_PORT) -> None:
    """本进程拉起的 NATS 还在就返回。否则端口上已有 nats-server 则复用，空闲则启动。"""
    if nats.is_running():
        return
    pids = find_pids_on_port(port)
    if not pids:
        log(f"no process listening on port {port}")
        nats.start()
        time.sleep(NATS_READY_SEC)
        return
    if pids and all(is_nats_server_pid(pid) for pid in pids):
        log(f"using existing nats-server on port {port}, pid(s): {pids}")
        return
    raise RuntimeError(
        f"port {port} is already in use by non-NATS pid(s) {pids}; "
        f"release the port before starting scheduler"
    )
