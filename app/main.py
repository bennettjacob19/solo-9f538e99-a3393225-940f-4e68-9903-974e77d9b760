"""NFSv3 write-back drill on a single-file export.

Simulates an NFSv3 server whose "disk" is one local file:
  - WRITE(UNSTABLE) lands in an in-memory dirty-block cache only.
  - COMMIT(block range) flushes dirty blocks in [from_block, to_block) to the
    file with one fsync (the sync-to-disk point) and drops them from the cache.
  - /admin/restart simulates a server reboot: uncommitted (UNSTABLE) writes are
    lost and the 8-byte write verifier (writeverf3) is regenerated.

The client side of the drill (/exercise/run) keeps every written block in a
pending map together with the verifier returned by its last WRITE. On flush it
COMMITs the range, compares verifiers, rewrites the latest content of every
still-unconfirmed block whose write verifier is stale, COMMITs again, and only
then releases the blocks the server confirmed as persisted. Blocks outside the
flushed range keep their pre-restart verifier, so a later flush of another
range still recognizes the earlier restart.
"""
from __future__ import annotations

import errno
import os
import secrets
import tempfile
import threading
import time
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

BLOCK_SIZE = int(os.environ.get("BLOCK_SIZE", "128"))
DATA_FILE = Path(os.environ.get("DATA_FILE", "data/export.bin"))
MAX_BLOCKS = 1 << 16
STABLE_HOWS = {"UNSTABLE", "DATA_SYNC", "FILE_SYNC"}


def new_verifier() -> str:
    """NFSv3 writeverf3 is 8 bytes; regenerated on every (re)boot."""
    return secrets.token_hex(8)


class NFSServer:
    """In-memory write-back cache in front of one local file (the disk)."""

    def __init__(self, path: Path, block_size: int) -> None:
        self.path = path
        self.block_size = block_size
        self.dirty: dict[int, bytes] = {}  # uncommitted UNSTABLE writes
        self.verifier = new_verifier()
        self.boot = 1
        # simulator metrics (kept across simulated reboots on purpose)
        self.requests = 0
        self.writes = 0
        self.commits = 0
        self.reads = 0
        self.syncs = 0
        self.lock = threading.Lock()
        # Metrics/counter lock is separate from the I/O lock so reads never
        # block behind a COMMIT that is fsyncing (or deliberately slow).
        self.metric_lock = threading.Lock()
        self.fault: dict | None = None  # next flush failure / slow sync (drill)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.touch(exist_ok=True)

    # caller must hold self.lock
    def _take_fault(self) -> dict | None:
        fault, self.fault = self.fault, None
        return fault

    def arm_fault(self, mode: str, after_bytes: int, delay_ms: int) -> dict:
        with self.lock:
            self.fault = {
                "mode": mode,
                "after_bytes": after_bytes,
                "delay_ms": delay_ms,
            }
        return dict(self.fault)

    # caller must hold self.lock
    def _fsync_dir(self) -> None:
        """Make the rename itself durable (best effort)."""
        try:
            dfd = os.open(self.path.parent, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(dfd)
        except OSError:
            pass
        finally:
            os.close(dfd)

    def _flush_blocks(self, blocks: dict[int, bytes]) -> None:
        """Persist every block in ``blocks`` with one fsync, all-or-nothing.

        The export file is never modified in place: the new image is built in
        a temporary file in the same directory, fsynced, and atomically
        renamed over the export.  A failure at any point (including after
        only part of a block was written) leaves the previous file intact,
        and a concurrent reader always opens either the complete old image or
        the complete new one.

        Caller must hold self.lock.
        """
        if blocks:
            fault = self._take_fault()
            fd, tmp_name = tempfile.mkstemp(
                dir=str(self.path.parent), prefix=f".{self.path.name}.", suffix=".tmp"
            )
            tmp = Path(tmp_name)
            try:
                with os.fdopen(fd, "r+b") as staged:
                    if self.path.exists():
                        with open(self.path, "rb") as old:
                            while chunk := old.read(1 << 20):
                                staged.write(chunk)
                    written = 0
                    for blk, data in blocks.items():
                        if fault and fault["mode"] == "fail":
                            remaining = fault["after_bytes"] - written
                            if remaining < len(data):
                                # Simulated crash mid-block: only part of this
                                # block reaches the staged file, which is then
                                # discarded; the real export is never touched.
                                staged.seek(blk * self.block_size)
                                staged.write(data[: max(remaining, 0)])
                                raise OSError(errno.EIO, "injected flush failure")
                        staged.seek(blk * self.block_size)
                        staged.write(data)
                        written += len(data)
                    staged.flush()
                    if fault and fault["mode"] == "slow":
                        time.sleep(fault["delay_ms"] / 1000)
                    os.fsync(staged.fileno())
                os.replace(tmp, self.path)
            except BaseException:
                try:
                    tmp.unlink()
                except OSError:
                    pass
                raise
            self._fsync_dir()
        else:
            # COMMIT of a range with no dirty blocks is still a sync point.
            with open(self.path, "r+b") as f:
                f.flush()
                os.fsync(f.fileno())
        self.syncs += 1  # every COMMIT/FILE_SYNC write is one sync-to-disk

    def write(self, block_no: int, data: bytes, stable_how: str) -> dict:
        if len(data) != self.block_size:
            raise ValueError("block size mismatch")
        with self.metric_lock:
            self.requests += 1
            self.writes += 1
        with self.lock:
            if stable_how == "UNSTABLE":
                self.dirty[block_no] = data
                committed = "UNSTABLE"
            else:  # DATA_SYNC / FILE_SYNC: straight to disk
                # If this fails the previous disk image and any pending
                # UNSTABLE content for this block are both left untouched.
                self._flush_blocks({block_no: data})
                # Disk now holds the new content: an older pending write for
                # the same block must never be flushed back over it.
                self.dirty.pop(block_no, None)
                committed = "FILE_SYNC"
            return {
                "block_no": block_no,
                "committed": committed,
                "verifier": self.verifier,
            }

    def commit(self, from_block: int, to_block: int) -> dict:
        with self.metric_lock:
            self.requests += 1
            self.commits += 1
        with self.lock:
            in_range = {
                b: d for b, d in self.dirty.items() if from_block <= b < to_block
            }
            persisted = sorted(in_range)
            # On failure this raises before the cache is touched: the disk
            # still holds the previous image and the pending blocks stay queued
            # for the next COMMIT.
            self._flush_blocks(in_range)  # fsync even when empty: the sync point
            for b in in_range:
                del self.dirty[b]
            return {
                "from_block": from_block,
                "to_block": to_block,
                "persisted": persisted,
                "verifier": self.verifier,
            }

    def read(self, from_block: int, to_block: int) -> bytes:
        with self.metric_lock:
            self.requests += 1
            self.reads += 1
        start = from_block * self.block_size
        length = (to_block - from_block) * self.block_size
        # No lock needed for the data path: _flush_blocks only installs
        # complete images via atomic rename, so this opens the old image while
        # a sync is in progress and the new one afterwards.
        with open(self.path, "rb") as f:
            f.seek(start)
            data = f.read(length)
        return data.ljust(length, b"\x00")  # never-written tail reads as zeros

    def restart(self) -> dict:
        with self.lock:
            dropped = sorted(self.dirty)
            self.dirty.clear()  # uncommitted writes are lost
            self.verifier = new_verifier()  # new boot -> new write verifier
            self.boot += 1
            return {
                "boot": self.boot,
                "verifier": self.verifier,
                "dropped_unstable_blocks": dropped,
            }

    def reset(self) -> dict:
        """Format the disk (truncate export, drop dirty). Not a reboot."""
        with self.lock:
            self.dirty.clear()
            self.fault = None
            # Atomic replacement keeps a concurrent reader on a complete image.
            fd, tmp_name = tempfile.mkstemp(
                dir=str(self.path.parent), prefix=f".{self.path.name}.", suffix=".tmp"
            )
            os.close(fd)
            os.replace(tmp_name, self.path)
            return {"truncated": True, "verifier": self.verifier}

    def stats(self) -> dict:
        with self.metric_lock:
            counters = {
                "requests": self.requests,
                "writes": self.writes,
                "commits": self.commits,
                "reads": self.reads,
                "syncs": self.syncs,
            }
        with self.lock:
            return {
                "boot": self.boot,
                "verifier": self.verifier,
                "block_size": self.block_size,
                "data_file": str(self.path),
                **counters,
                "dirty_blocks": sorted(self.dirty),
            }


server = NFSServer(DATA_FILE, BLOCK_SIZE)
app = FastAPI(title="NFSv3 write-back drill (single-file export)")


class WriteReq(BaseModel):
    block_no: int = Field(ge=0, lt=MAX_BLOCKS)
    data_hex: str
    stable_how: str = "UNSTABLE"


class FaultReq(BaseModel):
    mode: str = "fail"  # "fail": next flush errors after after_bytes bytes
    after_bytes: int = Field(default=0, ge=0)
    delay_ms: int = Field(default=0, ge=0, le=60000)


class CommitReq(BaseModel):
    from_block: int = Field(ge=0)
    to_block: int = Field(gt=0, le=MAX_BLOCKS)


@app.get("/")
def index() -> dict:
    return {
        "service": "NFSv3 write-back drill",
        "export": str(server.path),
        "block_size": server.block_size,
        "endpoints": [
            "POST /nfs/write",
            "POST /nfs/commit",
            "GET  /nfs/read",
            "POST /admin/restart",
            "POST /admin/reset",
            "POST /admin/fault",
            "POST /admin/fault/clear",
            "GET  /stats",
            "POST /exercise/run",
        ],
    }


@app.post("/nfs/write")
def nfs_write(req: WriteReq) -> dict:
    if req.stable_how not in STABLE_HOWS:
        raise HTTPException(422, f"stable_how must be one of {sorted(STABLE_HOWS)}")
    try:
        data = bytes.fromhex(req.data_hex)
    except ValueError:
        raise HTTPException(422, "data_hex is not valid hex")
    if len(data) != server.block_size:
        raise HTTPException(
            422,
            f"fixed-size blocks only: need {server.block_size} bytes, "
            f"got {len(data)}",
        )
    try:
        return server.write(req.block_no, data, req.stable_how)
    except OSError as e:
        # Simulated I/O failure: the old image is intact, respond 503.
        raise HTTPException(503, f"flush failed: {e}")


@app.post("/nfs/commit")
def nfs_commit(req: CommitReq) -> dict:
    if req.from_block >= req.to_block:
        raise HTTPException(422, "from_block must be < to_block")
    try:
        return server.commit(req.from_block, req.to_block)
    except OSError as e:
        raise HTTPException(503, f"flush failed: {e}")


@app.get("/nfs/read")
def nfs_read(
    from_block: int = Query(ge=0),
    to_block: int = Query(gt=0, le=MAX_BLOCKS),
) -> dict:
    if from_block >= to_block:
        raise HTTPException(422, "from_block must be < to_block")
    data = server.read(from_block, to_block)
    return {"from_block": from_block, "to_block": to_block, "data_hex": data.hex()}


@app.post("/admin/restart")
def admin_restart() -> dict:
    return server.restart()


@app.post("/admin/reset")
def admin_reset() -> dict:
    return server.reset()


@app.post("/admin/fault")
def admin_fault(req: FaultReq) -> dict:
    """Arm the next flush to fail after N bytes, or a slow sync (drill only).

    A "fail" fault fires on the next non-empty flush (COMMIT or DATA_SYNC/
    FILE_SYNC WRITE); a "slow" fault delays the fsync of the next non-empty
    flush."""
    if req.mode not in {"fail", "slow"}:
        raise HTTPException(422, "mode must be 'fail' or 'slow'")
    if req.mode == "slow" and req.delay_ms <= 0:
        raise HTTPException(422, "slow mode needs delay_ms > 0")
    return server.arm_fault(req.mode, req.after_bytes, req.delay_ms)


@app.post("/admin/fault/clear")
def admin_fault_clear() -> dict:
    server.fault = None
    return {"cleared": True}


@app.get("/stats")
def get_stats() -> dict:
    return server.stats()


@app.post("/exercise/run")
async def exercise_run() -> dict:
    """Full drill: write /docs as fixed-size blocks (UNSTABLE), simulate a
    server restart, then flush in two block-range segments, rewriting whatever
    the restart lost, and read the disk back for verification."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://nfsdrill"
    ) as c:
        stats0 = (await c.get("/stats")).json()
        await c.post("/admin/reset")  # clean disk so verification is honest

        # 1. fetch /docs and write it as fixed-size UNSTABLE blocks
        src = (await c.get("/docs")).content
        n = max(2, -(-len(src) // BLOCK_SIZE))  # ceil, at least 2 blocks
        src_padded = src.ljust(n * BLOCK_SIZE, b"\x00")
        pending: dict[int, dict] = {}  # block_no -> {data, verifier}
        for i in range(n):
            blk = src_padded[i * BLOCK_SIZE : (i + 1) * BLOCK_SIZE]
            w = (
                await c.post(
                    "/nfs/write",
                    json={
                        "block_no": i,
                        "data_hex": blk.hex(),
                        "stable_how": "UNSTABLE",
                    },
                )
            ).json()
            pending[i] = {"data": blk, "verifier": w["verifier"]}
        verifier_before = pending[0]["verifier"]

        # 2. simulate server restart: unstable writes lost, verifier changes
        rst = (await c.post("/admin/restart")).json()
        verifier_after = rst["verifier"]

        # 3. flush in two block-range segments
        mid = n // 2
        segments = [(0, mid), (mid, n)]
        known_verifier = verifier_before  # verifier the client last believed in
        seg_reports = []
        rewritten_all: list[int] = []
        released_all: list[int] = []
        for a, b in segments:
            c1 = (
                await c.post(
                    "/nfs/commit", json={"from_block": a, "to_block": b}
                )
            ).json()
            commit_verifier = c1["verifier"]
            verifier_changed = commit_verifier != known_verifier
            known_verifier = commit_verifier
            # blocks still unconfirmed whose write verifier is stale
            stale = [
                i
                for i in range(a, b)
                if i in pending and pending[i]["verifier"] != commit_verifier
            ]
            for i in stale:  # rewrite latest content of each stale block
                w = (
                    await c.post(
                        "/nfs/write",
                        json={
                            "block_no": i,
                            "data_hex": pending[i]["data"].hex(),
                            "stable_how": "UNSTABLE",
                        },
                    )
                ).json()
                pending[i]["verifier"] = w["verifier"]
            c2 = (
                await c.post(
                    "/nfs/commit", json={"from_block": a, "to_block": b}
                )
            ).json()
            persisted = sorted(c2["persisted"])
            # release only blocks this flush confirmed as persisted
            released = sorted(i for i in persisted if i in pending)
            for i in released:
                del pending[i]
            rewritten_all.extend(stale)
            released_all.extend(released)
            if verifier_changed:
                note = (
                    "commit verifier changed -> restart detected at flush "
                    "time; rewrote every unconfirmed block in range"
                )
            elif stale:
                note = (
                    "commit verifier unchanged, but pending blocks still "
                    "carried the pre-restart write verifier -> rewrote them"
                )
            else:
                note = "no rewrite needed"
            seg_reports.append(
                {
                    "range": [a, b],
                    "commit_verifier_changed": verifier_changed,
                    "rewritten": stale,
                    "released": released,
                    "pending_after": sorted(pending),
                    "note": note,
                }
            )

        # 4. read the disk back and verify against the source
        rd = (
            await c.get("/nfs/read", params={"from_block": 0, "to_block": n})
        ).json()
        disk = bytes.fromhex(rd["data_hex"])
        mismatch_at = next(
            (k for k in range(len(src_padded)) if disk[k] != src_padded[k]), None
        )
        stats1 = (await c.get("/stats")).json()

    return {
        "source": "/docs",
        "source_bytes": len(src),
        "block_size": BLOCK_SIZE,
        "blocks_total": n,
        "write_verifier": {
            "before_restart": verifier_before,
            "after_restart": verifier_after,
        },
        "restart": {
            "boot": rst["boot"],
            "dropped_unstable_blocks": rst["dropped_unstable_blocks"],
        },
        "segments": seg_reports,
        "rewritten_blocks": rewritten_all,
        "released_blocks": released_all,
        "server_requests": stats1["requests"] - stats0["requests"],
        "request_breakdown": {
            "writes": stats1["writes"] - stats0["writes"],
            "commits": stats1["commits"] - stats0["commits"],
            "reads": stats1["reads"] - stats0["reads"],
        },
        "syncs": stats1["syncs"] - stats0["syncs"],
        "disk_matches_source": mismatch_at is None,
        "first_mismatch_offset": mismatch_at,
        "client_pending_after": sorted(pending),
        "server_dirty_after": stats1["dirty_blocks"],
    }
