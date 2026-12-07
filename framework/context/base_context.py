"""策略状态。按字符串键读写，进程内只有一个实例。"""
from __future__ import annotations

from threading import Lock
from typing import Any


class Context:
    _instance: Context | None = None
    _guard = Lock()

    def __new__(cls) -> Context:
        if cls._instance is None:
            with cls._guard:
                if cls._instance is None:
                    instance = super().__new__(cls)
                    instance._data = {}
                    instance._data_lock = Lock()
                    cls._instance = instance
        return cls._instance

    def get(self, key: str, default: Any = None) -> Any:
        with self._data_lock:
            return self._data.get(key, default)

    def set(self, key: str, value: Any) -> None:
        with self._data_lock:
            self._data[key] = value
