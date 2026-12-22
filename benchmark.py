"""Programs that share a cache, programs that are killed, and the space that versions take. Writes results.json."""

import json
import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from blobcache import Cache, Server, publish
from test_blobcache import whole

MB = 1_000_000


class Alone(Cache):
    """A cache without locks: each program downloads into a part of its own, and the last one to finish wins."""

    def _download(self, sha, size):
        part = self.blobs / f"{sha}.{os.getpid()}.incomplete"
        self.blobs.mkdir(parents=True, exist_ok=True)
        self._receive(sha, part, 0, size)
        os.replace(part, self.blobs / sha)


def child(folder, url, kind):
    {"blobcache": Cache, "alone": Alone}[kind](folder, url).snapshot("team/data")


def start(folder, url, kind="blobcache"):
    return subprocess.Popen([sys.executable, __file__, "--child", str(folder), url, kind])


def repo(seed, count, size):
    rng = random.Random(seed)
    return {f"file {i:02}.bin": rng.randbytes(size) for i in range(count)}


def together(kind, programs=8):
    """Eight programs want the same 20 files at the same moment."""
    with tempfile.TemporaryDirectory() as folder:
        folder = Path(folder)
        publish(folder / "server", "team/data", repo(1, 20, MB))
        with Server(folder / "server", rate=50 * MB) as server:
            begin = time.perf_counter()
            running = [start(folder / "cache", server.url, kind) for _ in range(programs)]
            failed = sum(p.wait(120) != 0 for p in running)
            seconds = time.perf_counter() - begin
            whole(Cache(folder / "cache"))
            return {"MB sent": round(server.sent / MB, 1), "seconds": round(seconds, 2), "failed": failed}  # fmt: skip


def killed(seed, resume=True):
    """A program downloads 50 MB in about a second. Five programs are killed after a random time, one after the
    other, and then a sixth one finishes. Without `resume`, each one starts from the beginning."""
    rng = random.Random(seed)
    with tempfile.TemporaryDirectory() as folder:
        folder = Path(folder)
        content = repo(2, 1, 50 * MB)
        publish(folder / "server", "team/data", content)
        with Server(folder / "server", rate=50 * MB) as server:
            cache = Cache(folder / "cache", server.url)
            for _ in range(5):
                program = start(cache.folder, server.url)
                time.sleep(rng.uniform(0.2, 0.9))
                program.send_signal(signal.SIGKILL)
                program.wait()
                whole(cache)
                if not resume:
                    for part in cache.blobs.glob("*.incomplete"):
                        part.unlink()
            assert start(cache.folder, server.url).wait(60) == 0
            snap = cache.snapshot("team/data")
            assert all((snap / p).read_bytes() == d for p, d in content.items())
            return round(server.sent / MB, 1)


def space():
    """Ten versions of 20 files of 1 MB. Each version changes two files."""
    with tempfile.TemporaryDirectory() as folder:
        folder = Path(folder)
        files = repo(3, 20, MB)
        rng = random.Random(3)
        commits = []
        for _ in range(10):
            commits.append(publish(folder / "server", "team/data", dict(files)))
            for name in rng.sample(sorted(files), 2):
                files[name] = rng.randbytes(MB)
        result = {}
        with Server(folder / "server") as server:
            for links in ("symlink", "copy"):
                cache = Cache(folder / links, server.url, links=links)
                for commit in commits:
                    cache.snapshot("team/data", commit)
                used = sum(p.stat().st_size for p in cache.folder.rglob("*") if p.is_file() and not p.is_symlink())  # fmt: skip
                freed = cache.prune(lambda repo, commit, branches: commit == commits[-1])
                result[links] = {"MB": round(used / MB, 1), "MB freed by keeping the last": round(freed / MB, 1)}  # fmt: skip
            result["versions"] = len(commits)
            result["MB of all versions"] = round(10 * 20 * MB / MB, 1)
    return result


def speed():
    with tempfile.TemporaryDirectory() as folder:
        folder = Path(folder)
        commit = publish(folder / "server", "team/data", {"big": random.Random(4).randbytes(200 * MB), "small": b"x"})  # fmt: skip
        with Server(folder / "server") as server:
            cache = Cache(folder / "cache", server.url)
            begin = time.perf_counter()
            cache.fetch("team/data", "big")
            download = 200 / (time.perf_counter() - begin)
            result = {"MB per second, first download": round(download)}
            for name, revision in (("by branch", "main"), ("by commit", commit)):
                begin, count = time.perf_counter(), 0
                while time.perf_counter() - begin < 2:
                    cache.fetch("team/data", "small", revision)
                    count += 1
                result[f"cached fetches per second, {name}"] = round(count / (time.perf_counter() - begin))  # fmt: skip
            shutil.rmtree(cache.folder)
    return result


def main():
    results = {
        "together": {kind: together(kind) for kind in ("alone", "blobcache")},
        "killed": {
            "MB sent, continuing": [killed(seed) for seed in range(3)],
            "MB sent, from the start": [killed(seed, resume=False) for seed in range(3)],
        },
        "space": space(),
        "speed": speed(),
    }
    Path("results.json").write_text(json.dumps(results, indent=1))
    json.dump(results, sys.stdout, indent=1)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--child"]:
        child(*sys.argv[2:5])
    else:
        main()
