"""
Crash-atomic, checksummed snapshot files.

Protocol (the classic write-temp / fsync / rename / fsync-dir sequence):

    1. write  <path>.tmp.<pid>           (full contents, never touching the live file)
    2. fsync  the tmp file               (contents durable)
    3. link   <path>  ->  <path>.prev    (keep last good generation; atomic, no gap)
    4. rename <tmp>   ->  <path>         (rename(2) is atomic: readers see old OR new, never a mix)
    5. fsync  the directory              (the rename itself is durable)

A kill -9 or power cut at ANY point leaves either the old snapshot or the new one intact.
Readers (e.g. the Streamlit page) never need a lock.

File layout:   line 1: JSON header {"v":1,"seq":N,"len":L,"crc":C}\n   then L body bytes.
"""
import json
import os
import zlib
from typing import Optional, Tuple

from persistence.fsutil import fsync_dir

_VERSION = 1


class SnapshotCorrupt(Exception):
    pass


def write_snapshot(path: str, body: bytes, seq: int) -> None:
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    header = json.dumps(
        {"v": _VERSION, "seq": seq, "len": len(body), "crc": zlib.crc32(body) & 0xFFFFFFFF},
        separators=(",", ":"),
    ).encode() + b"\n"

    tmp = f"{path}.tmp.{os.getpid()}"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        view = memoryview(header + body)
        while view:                                   # write() may be partial
            n = os.write(fd, view)
            view = view[n:]
        os.fsync(fd)
    finally:
        os.close(fd)

    prev = path + ".prev"
    if os.path.exists(path):
        try:
            tmp_prev = f"{prev}.tmp.{os.getpid()}"
            if os.path.exists(tmp_prev):
                os.unlink(tmp_prev)
            os.link(path, tmp_prev)                   # hard link: no copy, no window without a file
            os.replace(tmp_prev, prev)
        except (OSError, NotImplementedError):
            pass                                      # e.g. filesystem without hard links; .prev is best-effort
    os.replace(tmp, path)
    fsync_dir(directory)


def _read_one(path: str) -> Tuple[int, bytes]:
    with open(path, "rb") as f:
        raw = f.read()
    nl = raw.find(b"\n")
    if nl < 0:
        raise SnapshotCorrupt("no header")
    try:
        header = json.loads(raw[:nl])
        body = raw[nl + 1:]
        if header["len"] != len(body):
            raise SnapshotCorrupt(f"length mismatch {header['len']} != {len(body)}")
        if header["crc"] != (zlib.crc32(body) & 0xFFFFFFFF):
            raise SnapshotCorrupt("crc mismatch")
        return int(header["seq"]), body
    except (ValueError, KeyError) as e:
        raise SnapshotCorrupt(str(e))


def read_snapshot(path: str) -> Optional[Tuple[int, bytes, str]]:
    """Return (seq, body, which) from the newest *valid* generation, or None.
    `which` is "current" / "prev" / "legacy" (a pre-existing plain-JSON file from the old TxtRepository)."""
    for suffix, label in (("", "current"), (".prev", "prev")):
        p = path + suffix
        if not os.path.exists(p):
            continue
        try:
            seq, body = _read_one(p)
            return seq, body, label
        except (SnapshotCorrupt, OSError):
            continue
    # Backward compatibility: the old repository wrote bare JSON with no header.
    if os.path.exists(path):
        try:
            with open(path, "rb") as f:
                raw = f.read()
            if raw.strip():
                json.loads(raw)
                return 0, raw, "legacy"
        except (ValueError, OSError):
            pass
    return None
