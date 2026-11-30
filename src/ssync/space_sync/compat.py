"""Small Python 3.9+ compatibility helpers for the dependency-free space core."""

from __future__ import annotations

import socket
import sys
from dataclasses import dataclass as _dataclass
from typing import TYPE_CHECKING, Any

# Before Python 3.10, socket.timeout was a separate OSError subclass, not TimeoutError.
SOCKET_TIMEOUT: tuple[type[OSError], ...] = (
    (TimeoutError,) if socket.timeout is TimeoutError else (TimeoutError, socket.timeout)
)
SOCKET_NONBLOCKING: tuple[type[OSError], ...] = (BlockingIOError, *SOCKET_TIMEOUT)

if TYPE_CHECKING:
    from dataclasses import dataclass as slotted_dataclass
else:
    if sys.version_info >= (3, 10):

        def slotted_dataclass(cls: Any = None, **kwargs: Any) -> Any:
            kwargs.setdefault("slots", True)
            return _dataclass(**kwargs) if cls is None else _dataclass(cls, **kwargs)
    else:

        def slotted_dataclass(cls: Any = None, **kwargs: Any) -> Any:
            kwargs.pop("slots", None)
            return _dataclass(**kwargs) if cls is None else _dataclass(cls, **kwargs)
