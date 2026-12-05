#!/usr/bin/env python3
"""Self-test for the stable-write / flush consistency fixes.

Covers, against a live server (BASE, default http://127.0.0.1:8000):
  A. stable overwrite invalidates the same block's pending UNSTABLE content,
     while other blocks and later UNSTABLE writes still flush normally;
  B. a mid-block flush failure leaves the previous complete block on disk,
     keeps pending content queued for the next COMMIT, and a retry succeeds;
  C. a read of the same block issued while a (slow) sync is in progress
     returns immediately with the previous complete block, not a partial one.

Usage: BASE=http://127.0.0.1:8000 python3 scripts/stability_selftest.py
"""
from __future__ import annotations

import os
import sys
import threading
import time

import httpx

BASE = os.environ.get("BASE", "http://127.0.0.1:8000")
BLOCK = 128
ZERO = bytes(BLOCK)


def blk(tag: str) -> bytes:
    """A full block with a recognizable tag, padded with the tag's byte."""
    raw = tag.encode()
    assert len(raw) < BLOCK, tag
    fill = raw[0]
    out = raw + bytes([fill]) * (BLOCK - len(raw))
    assert len(out) == BLOCK
    return out


def get_block(c: httpx.Client, n: int) -> bytes:
    r = c.get("/nfs/read", params={"from_block": n, "to_block": n + 1})
    assert r.status_code == 200, r.text
    return bytes.fromhex(r.json()["data_hex"])


def write(c: httpx.Client, n: int, data: bytes, how: str = "UNSTABLE") -> httpx.Response:
    return c.post(
        "/nfs/write",
        json={"block_no": n, "data_hex": data.hex(), "stable_how": how},
    )


def commit(c: httpx.Client, a: int, b: int) -> httpx.Response:
    return c.post("/nfs/commit", json={"from_block": a, "to_block": b})


def reset(c: httpx.Client) -> None:
    assert c.post("/admin/reset").status_code == 200
    assert c.post("/admin/fault/clear").status_code == 200


def arm(c: httpx.Client, mode: str, after_bytes: int = 0, delay_ms: int = 0) -> None:
    r = c.post(
        "/admin/fault",
        json={"mode": mode, "after_bytes": after_bytes, "delay_ms": delay_ms},
    )
    assert r.status_code == 200, r.text


def stats(c: httpx.Client) -> dict:
    return c.get("/stats").json()


def ok(msg: str) -> None:
    print(f"PASS: {msg}")


def scenario_a(c: httpx.Client) -> None:
    print("== A: stable overwrite then flush ==")
    reset(c)
    s0 = stats(c)
    # pending UNSTABLE content for blocks 0..2
    assert write(c, 0, blk("A-unstable")).status_code == 200
    assert write(c, 1, blk("B-unstable")).status_code == 200
    assert stats(c)["dirty_blocks"] == [0, 1]

    # stable write over the same block must succeed and invalidate block 0's
    # pending content; block 1 stays pending.
    r = write(c, 0, blk("A-stable"), "FILE_SYNC")
    assert r.status_code == 200, r.text
    assert r.json()["committed"] == "FILE_SYNC"
    assert get_block(c, 0) == blk("A-stable"), "disk must hold the stable value"
    assert stats(c)["dirty_blocks"] == [1], "same-block pending content must be dropped"

    # a later UNSTABLE write (block 2) and the untouched block 1 still flush.
    assert write(c, 2, blk("C-later-unstable")).status_code == 200
    r = commit(c, 0, 3)
    assert r.status_code == 200, r.text
    assert r.json()["persisted"] == [1, 2], r.text
    assert get_block(c, 0) == blk("A-stable")
    assert get_block(c, 1) == blk("B-unstable")
    assert get_block(c, 2) == blk("C-later-unstable")
    assert stats(c)["dirty_blocks"] == []

    # DATA_SYNC has the same invalidation rule.
    assert write(c, 0, blk("D-unstable")).status_code == 200
    r = write(c, 0, blk("D-datasync"), "DATA_SYNC")
    assert r.status_code == 200, r.text
    assert stats(c)["dirty_blocks"] == []
    assert get_block(c, 0) == blk("D-datasync")
    assert commit(c, 0, 1).json()["persisted"] == []

    s1 = stats(c)
    assert s1["syncs"] - s0["syncs"] == 4, (s0["syncs"], s1["syncs"])  # FILE_SYNC+DATA_SYNC+2 COMMIT
    ok("stable overwrite replaced disk value, voided same-block pending data; "
       "other/later blocks flushed; stable syncs counted")


def scenario_b(c: httpx.Client) -> None:
    print("== B: mid-block failure then read-back and flush ==")
    reset(c)
    # baseline: block 0 fully stable on disk
    assert write(c, 0, blk("B0-old"), "FILE_SYNC").status_code == 200
    assert write(c, 0, blk("B0-new")).status_code == 200
    assert write(c, 1, blk("B1-new")).status_code == 200
    assert write(c, 2, blk("B2-new")).status_code == 200
    syncs_before = stats(c)["syncs"]

    # fail after only half of one block reaches the staging file
    arm(c, "fail", after_bytes=BLOCK // 2)
    r = commit(c, 0, 3)
    assert r.status_code == 503, (r.status_code, r.text)
    # disk still holds complete pre-write blocks; nothing half-new
    assert get_block(c, 0) == blk("B0-old"), "block 0 must be the complete old value"
    assert get_block(c, 1) == ZERO
    assert get_block(c, 2) == ZERO
    # pending content survives for the next COMMIT; no sync happened
    assert stats(c)["dirty_blocks"] == [0, 1, 2]
    assert stats(c)["syncs"] == syncs_before

    # retry (fault was one-shot) persists everything
    r = commit(c, 0, 3)
    assert r.status_code == 200, r.text
    assert r.json()["persisted"] == [0, 1, 2]
    assert get_block(c, 0) == blk("B0-new")
    assert get_block(c, 1) == blk("B1-new")
    assert get_block(c, 2) == blk("B2-new")

    # failing stable write: old image intact, existing pending write preserved
    assert write(c, 1, blk("B1-pending")).status_code == 200
    arm(c, "fail", after_bytes=BLOCK // 2)
    r = write(c, 1, blk("B1-stable"), "FILE_SYNC")
    assert r.status_code == 503, r.text
    assert get_block(c, 1) == blk("B1-new"), "stable write failure must not tear disk"
    assert stats(c)["dirty_blocks"] == [1]
    r = commit(c, 0, 2)
    assert r.status_code == 200, r.text
    assert r.json()["persisted"] == [1]
    assert get_block(c, 1) == blk("B1-pending")

    # failing COMMIT on a clean range does not consume pending data either
    assert write(c, 3, blk("B3-pending")).status_code == 200
    arm(c, "fail", after_bytes=0)
    assert commit(c, 3, 4).status_code == 503
    assert get_block(c, 3) == ZERO
    assert stats(c)["dirty_blocks"] == [3]
    assert commit(c, 3, 4).status_code == 200
    assert get_block(c, 3) == blk("B3-pending")
    ok("half-block flush failure kept old complete blocks and queued writes; "
       "retry flushed; stable-write failure preserved pending data")


def scenario_c(c: httpx.Client) -> None:
    print("== C: read the same block during a sync ==")
    reset(c)
    assert write(c, 0, blk("C0-old"), "FILE_SYNC").status_code == 200
    assert write(c, 0, blk("C0-new")).status_code == 200

    delay_ms = 1200
    arm(c, "slow", delay_ms=delay_ms)
    result: dict = {}

    def do_commit() -> None:
        result["resp"] = commit(c, 0, 1)

    t = threading.Thread(target=do_commit)
    t.start()
    time.sleep(0.2)  # commit is now sleeping in the fsync stage
    assert t.is_alive(), "commit should still be syncing"
    t0 = time.monotonic()
    data = get_block(c, 0)
    elapsed = time.monotonic() - t0
    assert data == blk("C0-old"), "during sync a read must see the old complete block"
    assert elapsed < delay_ms / 1000 / 2, f"read blocked behind sync: {elapsed:.3f}s"
    # a wider read of the whole range is equally complete
    r = c.get("/nfs/read", params={"from_block": 0, "to_block": 4})
    assert r.status_code == 200
    assert bytes.fromhex(r.json()["data_hex"])[:BLOCK] == blk("C0-old")
    t.join()
    assert result["resp"].status_code == 200, result["resp"].text
    assert result["resp"].json()["persisted"] == [0]
    assert get_block(c, 0) == blk("C0-new")

    # same property for a slow DATA_SYNC/FILE_SYNC write
    reset(c)
    assert write(c, 0, blk("C1-old"), "FILE_SYNC").status_code == 200
    assert write(c, 0, blk("C1-pending")).status_code == 200

    def do_stable() -> None:
        result["stable"] = write(c, 0, blk("C1-new"), "FILE_SYNC")

    arm(c, "slow", delay_ms=delay_ms)
    t = threading.Thread(target=do_stable)
    t.start()
    time.sleep(0.2)
    assert t.is_alive(), "stable write should still be syncing"
    t0 = time.monotonic()
    data = get_block(c, 0)
    elapsed = time.monotonic() - t0
    assert data == blk("C1-old")
    assert elapsed < delay_ms / 1000 / 2, f"read blocked behind sync: {elapsed:.3f}s"
    t.join()
    assert result["stable"].status_code == 200, result["stable"].text
    assert get_block(c, 0) == blk("C1-new")
    assert stats(c)["dirty_blocks"] == []
    ok("reads during COMMIT and during stable sync returned the old complete "
       "block immediately; the synced value was visible afterwards")


def main() -> int:
    with httpx.Client(base_url=BASE, timeout=30.0) as c:
        boot = stats(c)["boot"]
        try:
            scenario_a(c)
            scenario_b(c)
            scenario_c(c)
        finally:
            c.post("/admin/fault/clear")
        assert stats(c)["boot"] == boot, "these scenarios must not reboot the server"
    print("STABILITY SELFTEST OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
