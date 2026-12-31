"""Free space on the drives downloads go to, for ``DownloadQueue(min_free=)``.

A drive that doesn't answer (a network share, an unplugged disk) can hang whoever asks it, for good. So
every folder is asked in a thread of its own that nothing waits for without a time limit, and an answer
that is old counts as none.
"""

from __future__ import annotations

import os
import shutil
import threading
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field, replace

CHECK_EVERY = 5.0  # seconds between two looks while downloads are queued
ANSWER_WAIT = 5.0  # the longest a download waits for a drive's answer
EXPIRES = 3 * CHECK_EVERY  # an answer older than this says nothing any more


@dataclass(frozen=True)
class Drive:
    device: int
    mount: str  # where it is mounted
    free: int  # bytes
    at: float = field(default_factory=time.monotonic)
    wrote: tuple[int, int] = (0, 0)  # ``Space.wrote`` when it was asked: to this drive, to all


def look(folder: str) -> Drive:
    """The drive ``folder`` is on. Any of these calls may hang, or raise OSError."""
    device = os.stat(folder).st_dev
    mount = os.path.realpath(folder)
    while not os.path.ismount(mount) and mount != os.path.dirname(mount):
        mount = os.path.dirname(mount)
    return Drive(device, mount, shutil.disk_usage(folder).free)


class Space:
    """The last answer of each folder's drive. ``changed`` is called after every answer, from the
    thread that got it."""

    def __init__(self, changed: Callable[[], None]):
        self._changed = changed
        self._lock = threading.Lock()  # held only for the dicts below, never while asking
        self._device: dict[str, int] = {}  # folder -> its drive
        self._drives: dict[int, Drive] = {}  # one answer per drive, whichever folder asked last
        self._asking: dict[str, tuple[float, threading.Event]] = {}  # folder -> (since, answered)
        self._wrote: dict[int, int] = {}  # drive -> bytes written to it so far
        self._wrote_all = 0

    def wrote(self, folder: str, size: int) -> None:
        """Count what was written into ``folder``: an answer from before it doesn't know of it."""
        with self._lock:
            self._wrote_all += size
            if (device := self._device.get(folder)) is not None:
                self._wrote[device] = self._wrote.get(device, 0) + size

    def since(self, drive: Drive) -> tuple[int, int]:
        """Bytes written since ``drive`` was asked: to that drive, and to all of them."""
        with self._lock:
            return self._wrote.get(drive.device, 0) - drive.wrote[0], self._wrote_all - drive.wrote[1]

    def ask(self, folders: Iterable[str], wait: float = 0, stop: threading.Event | None = None) -> None:
        """Ask for each folder's drive again, unless its last question is still open. With ``wait``,
        return once all have answered or been silent for that many seconds, or ``stop`` is set."""
        asked = []
        with self._lock:
            for folder in set(folders):
                if folder not in self._asking:
                    self._asking[folder] = (time.monotonic(), threading.Event())
                    threading.Thread(target=self._ask, args=(folder,), name="space", daemon=True).start()
                asked.append(self._asking[folder])
        if wait:
            for since, answered in asked:  # one silent for longer already isn't waited for again
                while not answered.is_set() and (left := since + wait - time.monotonic()) > 0:
                    if stop and stop.is_set():
                        return
                    answered.wait(min(0.1, left))

    def _ask(self, folder: str) -> None:
        with self._lock:
            wrote, wrote_all = dict(self._wrote), self._wrote_all
        try:
            drive = look(folder)
            drive = replace(drive, wrote=(wrote.get(drive.device, 0), wrote_all))
        except (OSError, ValueError):  # ValueError: a path no system call takes
            drive = None
        with self._lock:
            _, answered = self._asking.pop(folder)
            if drive is None:
                self._device.pop(folder, None)
            else:
                self._device[folder] = drive.device
                known = self._drives.get(drive.device)
                if known is None or known.at <= drive.at:
                    self._drives[drive.device] = drive
        answered.set()
        self._changed()

    def drive(self, folder: str) -> Drive | None:
        """The drive ``folder`` is on, as last answered, or None when that isn't known."""
        with self._lock:
            drive = self._drives.get(self._device.get(folder))
        return drive if drive and time.monotonic() - drive.at < EXPIRES else None
