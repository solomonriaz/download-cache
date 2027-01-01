import fcntl
import hashlib
import json
import os
import random
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from blobcache import Cache, Server, _lock, _sha256, publish

HERE = Path(__file__).parent
FETCH = "import sys; sys.path.insert(0, sys.argv[3]); from blobcache import Cache; Cache(sys.argv[1], sys.argv[2]).snapshot('team/data')"  # fmt: skip


def whole(cache):
    """Every blob is what its name says, and every file of every version is complete."""
    for blob in cache.blobs.glob("*"):
        if len(blob.name) == 64:
            assert _sha256(blob) == blob.name
    for listing in cache.folder.glob("*/commits/*.json"):
        files = json.loads(listing.read_bytes())["files"]
        snap = listing.parent.parent / "snapshots" / listing.stem
        for path, meta in files.items():
            if (snap / path).is_symlink() or (snap / path).exists():
                assert hashlib.sha256((snap / path).read_bytes()).hexdigest() == meta["sha256"]


@pytest.fixture
def server(tmp_path):
    with Server(tmp_path / "server") as s:
        yield s


def files(seed, count=4, size=5000):
    rng = random.Random(seed)
    return {f"part {i}.bin" if i else "data/a/b.txt": rng.randbytes(size) for i in range(count)}


def test_versions_share_their_files(tmp_path, server):
    first = files(1)
    second = dict(first, **{"part 1.bin": b"new"})
    one = publish(server.root, "team/data", first)
    cache = Cache(tmp_path / "cache", server.url)
    snap = cache.snapshot("team/data")
    assert {p: (snap / p).read_bytes() for p in first} == first
    two = publish(server.root, "team/data", second)
    snap2 = cache.snapshot("team/data")
    assert snap2.name == two != one and (snap2 / "part 1.bin").read_bytes() == b"new"
    assert cache.snapshot("team/data", one) == snap
    report = cache.scan()
    assert report["blobs"] == 5 and report["unused"] == [] and report["incomplete"] == 0
    assert report["repos"]["team/data"]["refs"] == {"main": two}
    assert (snap2 / "data/a/b.txt").is_symlink()
    whole(cache)


def test_one_file_and_errors(tmp_path, server):
    content = files(2)
    publish(server.root, "solo", content, branch="dev")
    cache = Cache(tmp_path / "cache", server.url)
    path = cache.fetch("solo", "data/a/b.txt", "dev")
    assert path.read_bytes() == content["data/a/b.txt"]
    assert cache.scan()["repos"]["solo"]["versions"][path.parts[-4]]["files"] == 1
    with pytest.raises(FileNotFoundError):
        cache.fetch("solo", "missing", "dev")
    with pytest.raises(LookupError):
        cache.fetch("solo", "data/a/b.txt", "main")
    with pytest.raises(LookupError):
        cache.fetch("other", "x")


def test_without_a_server(tmp_path):
    root = tmp_path / "server"
    commit = publish(root, "team/data", files(3))
    with Server(root) as s:
        cache = Cache(tmp_path / "cache", s.url, timeout=2)
        cache.snapshot("team/data")
        cache.fetch("team/data", "part 1.bin")
        url = s.url
    cache = Cache(tmp_path / "cache", url, timeout=2)
    assert cache.fetch("team/data", "part 2.bin").exists()
    assert cache.snapshot("team/data", commit).name == commit
    with pytest.raises(ConnectionError):
        cache.snapshot("team/other")
    assert Cache(tmp_path / "cache").fetch("team/data", "part 3.bin").exists()


@pytest.mark.parametrize("name", ["../x", "a/b/c", "a--b", ".", "a/..", "", "a b", "a\\b"])
def test_names_stay_inside(tmp_path, name):
    with pytest.raises(ValueError):
        Cache(tmp_path).fetch(name, "x")


@pytest.mark.parametrize("path", ["../escape", "/etc/passwd", "a//b", "a/./b", "a\\b", "x\0", ""])
def test_a_server_cannot_write_outside(tmp_path, server, path):
    commit = publish(server.root, "team/data", {"ok": b"1"})
    home = server.root / "team--data" / "commits"
    files = json.loads((home / f"{commit}.json").read_bytes())["files"]
    files[path] = files.pop("ok")
    (home / f"{commit}.json").write_text(json.dumps({"files": files}))
    with pytest.raises(ValueError):
        Cache(tmp_path / "cache", server.url).snapshot("team/data")
    assert not any(p.is_file() for p in (tmp_path / "cache").rglob("*") if "commits" in p.parts)


def test_wrong_bytes_are_refused(tmp_path, server):
    commit = publish(server.root, "team/data", {"a": b"right"})
    sha = hashlib.sha256(b"right").hexdigest()
    (server.root / "objects" / sha).write_bytes(b"wrong")
    cache = Cache(tmp_path / "cache", server.url)
    with pytest.raises(ValueError, match="wrong bytes"):
        cache.fetch("team/data", "a")
    assert not (cache.blobs / sha).exists() and not (cache.blobs / f"{sha}.incomplete").exists()
    listing = server.root / "team--data" / "commits" / f"{commit}.json"
    listing.write_text(json.dumps({"files": {"a": {"sha256": "0" * 64, "size": 5}}}))
    with pytest.raises(ValueError, match="does not belong"):
        Cache(tmp_path / "other", server.url).fetch("team/data", "a")


def test_a_stopped_download_continues(tmp_path, server):
    data = random.Random(4).randbytes(300_000)
    sha = hashlib.sha256(data).hexdigest()
    publish(server.root, "team/data", {"big": data, "empty": b""})
    cache = Cache(tmp_path / "cache", server.url)
    cache.blobs.mkdir(parents=True)
    (cache.blobs / f"{sha}.incomplete").write_bytes(data[:100_000])
    assert cache.fetch("team/data", "big").read_bytes() == data
    assert server.sent == 200_000
    assert cache.fetch("team/data", "empty").read_bytes() == b""
    # A part with wrong bytes in it is noticed at the end, and the file comes again.
    cache2 = Cache(tmp_path / "cache2", server.url)
    cache2.blobs.mkdir(parents=True)
    (cache2.blobs / f"{sha}.incomplete").write_bytes(b"x" * 100_000)
    assert cache2.fetch("team/data", "big").read_bytes() == data
    assert server.sent == 200_000 + 200_000 + 300_000


def run(folder, url):
    return subprocess.Popen([sys.executable, "-c", FETCH, str(folder), url, str(HERE)])


def test_programs_at_the_same_time(tmp_path):
    root = tmp_path / "server"
    content = files(5, count=6, size=400_000)
    publish(root, "team/data", content)
    with Server(root, rate=8e6) as s:
        programs = [run(tmp_path / "cache", s.url) for _ in range(6)]
        assert [p.wait(60) for p in programs] == [0] * 6
        assert s.sent == sum(map(len, content.values()))
    whole(Cache(tmp_path / "cache"))


def test_programs_that_are_killed(tmp_path):
    root = tmp_path / "server"
    content = files(6, count=2, size=2_000_000)
    publish(root, "team/data", content)
    rng = random.Random(6)
    with Server(root, rate=8e6) as s:
        cache = Cache(tmp_path / "cache", s.url)
        for _ in range(12):
            program = run(cache.folder, s.url)
            time.sleep(rng.uniform(0.05, 0.4))
            program.send_signal(signal.SIGKILL)
            program.wait(10)
            whole(cache)
        snap = cache.snapshot("team/data")
        assert {p: (snap / p).read_bytes() for p in content} == content
        assert s.sent < 2 * sum(map(len, content.values()))
    whole(cache)


def test_prune(tmp_path, server):
    first = files(7)
    one = publish(server.root, "team/data", first)
    cache = Cache(tmp_path / "cache", server.url)
    cache.snapshot("team/data")
    publish(server.root, "team/data", dict(first, **{"part 1.bin": b"new"}))
    cache.snapshot("team/data")
    assert cache.prune(lambda repo, commit, branches: True) == 0
    assert cache.prune() == len(first["part 1.bin"])
    assert one not in cache.scan()["repos"]["team/data"]["versions"]
    assert cache.scan()["unused"] == [] and cache.scan()["blobs"] == 4
    whole(cache)


def test_prune_while_others_fetch(tmp_path, server):
    """Versions come and go, but no link ever points to a blob that is gone."""
    versions = [
        publish(server.root, "team/data", files(10 + i, count=3, size=2000)) for i in range(4)
    ]
    cache = Cache(tmp_path / "cache", server.url)
    stop = time.time() + 1.5
    problems, rounds = [], []

    def fetch(i):
        while time.time() < stop:
            snap = cache.snapshot("team/data", versions[i % 4])
            # `prune` may delete the version after this, so it has to wait while we look.
            with _lock(cache.folder / ".lock", fcntl.LOCK_SH):
                problems.extend(p for p in snap.rglob("*") if p.is_symlink() and not p.exists())
            rounds.append(i)

    def prune():
        while time.time() < stop:
            cache.prune(lambda repo, commit, branches: random.random() < 0.5)
            rounds.append("prune")

    def guarded(work, *args):
        try:
            work(*args)
        except Exception as error:  # noqa: BLE001
            problems.append(error)

    threads = [threading.Thread(target=guarded, args=(fetch, i)) for i in range(4)]
    threads.append(threading.Thread(target=guarded, args=(prune,)))
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert problems == []
    assert rounds.count("prune") > 10 and len(rounds) > 50
    whole(cache)


def test_copies_where_links_are_not_allowed(tmp_path, server):
    content = files(8)
    publish(server.root, "team/data", content)
    cache = Cache(tmp_path / "cache", server.url, links="copy")
    snap = cache.snapshot("team/data")
    assert not any(p.is_symlink() for p in snap.rglob("*"))
    assert {p: (snap / p).read_bytes() for p in content} == content
    publish(server.root, "team/data", {"x": b"1"})
    cache.snapshot("team/data")
    assert cache.prune() == 2 * sum(map(len, content.values()))
    with pytest.raises(ValueError):
        Cache(tmp_path, links="hard")


def test_stopped_programs_leave_no_names_behind(tmp_path, server):
    publish(server.root, "team/data", files(9))
    cache = Cache(tmp_path / "cache", server.url)
    cache.snapshot("team/data")
    left = cache.folder / "team--data" / "refs" / ".main.1.2.tmp"
    left.write_text("half")
    os.utime(left, (0, 0))
    cache.prune()
    assert not left.exists()
