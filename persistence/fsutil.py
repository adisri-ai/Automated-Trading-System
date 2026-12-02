"""
Thin portability layer over the POSIX durability primitives this system relies on.

Linux (production / Docker)   : fdatasync, directory fsync, posix_fallocate, flock
Windows (local development)   : falls back to fsync / no-op / msvcrt locking

Everything durable in this project (WAL, snapshots, lock files) goes through here so
the platform differences live in exactly one place.
"""
import os
import sys

_IS_WINDOWS = sys.platform.startswith("win")


def fdatasync(fd: int) -> None:
    """Flush file *data* (and only the metadata needed to read it back) to stable storage.

    fdatasync() skips flushing mtime/atime updates that fsync() would also force, which
    makes it measurably cheaper on a pre-allocated file (no size change => no metadata
    journal commit)."""
    if hasattr(os, "fdatasync"):
        os.fdatasync(fd)
    else:                                   # macOS / Windows
        os.fsync(fd)


def fsync_dir(path: str) -> None:
    """A rename/create/unlink is only durable once the *directory* is fsynced.
    Without this, a power loss can lose a file whose contents were fully fsynced."""
    if _IS_WINDOWS:
        return                              # directories cannot be opened/fsynced on NTFS
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def preallocate(fd: int, size: int) -> None:
    """Reserve disk blocks up-front so later appends do not change the file size.
    Cheaper fdatasync + no ENOSPC surprise in the middle of a trading session."""
    try:
        if hasattr(os, "posix_fallocate"):
            os.posix_fallocate(fd, 0, size)
            return
    except OSError:
        pass
    os.ftruncate(fd, size)                  # sparse fallback


class FileLock:
    """Process-wide advisory exclusive lock (flock on POSIX, msvcrt on Windows).

    The kernel releases it automatically when the process dies - even on kill -9 -
    which is exactly why it beats a PID file for 'only one trading process' semantics."""

    def __init__(self, path: str):
        self.path = path
        self._fd = None

    def acquire(self) -> bool:
        os.makedirs(os.path.dirname(os.path.abspath(self.path)) or ".", exist_ok=True)
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            if _IS_WINDOWS:
                import msvcrt
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            return False
        os.ftruncate(fd, 0)
        os.write(fd, str(os.getpid()).encode())
        self._fd = fd
        return True

    def release(self) -> None:
        if self._fd is None:
            return
        try:
            if _IS_WINDOWS:
                import msvcrt
                msvcrt.locking(self._fd, msvcrt.LK_UNLCK, 1)
            os.close(self._fd)              # closing the fd drops a POSIX flock
        finally:
            self._fd = None
