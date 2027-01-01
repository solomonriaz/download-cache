"""A download cache that stores each file once, and stays whole when programs share it or stop halfway.

Every file is stored under its SHA-256 in blobs/. A version of a repository is a folder of links to these
blobs, in <repo>/snapshots/<commit>/. A branch name is a small file in <repo>/refs/ that holds the commit it
pointed to the last time. So ten versions that share most of their files take the space of one, and each
file can still be opened by its path.

Several programs can use one cache at the same time. A file is downloaded by one of them, and the others wait
for it. A program that is stopped halfway leaves a part that the next one continues. Nothing that is not
complete and checked ever gets a name that a reader would open.
"""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import os
import re
import shutil
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable, Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,95}")
COMMIT = re.compile(r"[0-9a-f]{40}")
SHA = re.compile(r"[0-9a-f]{64}")
BLOCK = 1 << 16
MAX_LISTING = 64 << 20


def _repo_folder(repo: str) -> str:
    """team/data becomes team--data. Names come from users and servers, so they must not leave the cache."""
    parts = repo.split("/")
    if not 1 <= len(parts) <= 2 or not all(NAME.fullmatch(p) and "--" not in p and p.strip(".") for p in parts):  # fmt: skip
        raise ValueError(f"not a repository name: {repo!r}")
    return "--".join(parts)


def _revision(revision: str) -> str:
    if not (COMMIT.fullmatch(revision) or (NAME.fullmatch(revision) and revision.strip("."))):
        raise ValueError(f"not a branch or a commit: {revision!r}")
    return revision


def _file_path(path: str) -> str:
    parts = path.split("/")
    if not 0 < len(path) <= 1000 or not all(p and p not in (".", "..") and "\\" not in p and "\0" not in p for p in parts):  # fmt: skip
        raise ValueError(f"not a file path: {path!r}")
    return path


def _canonical(files: dict[str, dict[str, Any]]) -> bytes:
    return json.dumps({"files": files}, sort_keys=True, separators=(",", ":")).encode()


def _commit_of(files: dict[str, dict[str, Any]]) -> str:
    """A commit is named after its list of files, so the name says what is in it."""
    return hashlib.sha256(_canonical(files)).hexdigest()[:40]


def _checked(files: Any) -> dict[str, dict[str, Any]]:
    """A list of files from a server, or refused."""
    if type(files) is not dict:
        raise ValueError("the list of files is damaged")
    for path, meta in files.items():
        _file_path(path)
        if not (isinstance(meta, dict) and set(meta) == {"sha256", "size"} and isinstance(meta["sha256"], str) and SHA.fullmatch(meta["sha256"])):  # fmt: skip
            raise ValueError("the list of files is damaged")
        if type(meta["size"]) is not int or meta["size"] < 0:
            raise ValueError("the list of files is damaged")
    paths = set(files)
    if any("/".join(p.split("/")[:i]) in paths for p in paths for i in range(1, p.count("/") + 1)):
        raise ValueError("a file and a folder have the same name")
    return files


def _write(path: Path, data: bytes) -> None:
    """All or nothing: under another name first."""
    path.parent.mkdir(parents=True, exist_ok=True)
    other = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    with open(other, "wb") as file:
        file.write(data)
        file.flush()
        os.fsync(file.fileno())
    os.replace(other, path)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as file:
        while block := file.read(1 << 20):
            digest.update(block)
    return digest.hexdigest()


def _sizes(paths: Iterable[Path]) -> dict[str, int]:
    """Sizes of files that other programs may rename or delete at the same moment."""
    sizes = {}
    for path in paths:
        with contextlib.suppress(FileNotFoundError):
            sizes[path.name] = path.stat().st_size
    return sizes


@contextlib.contextmanager
def _lock(path: Path, mode: int) -> Iterator[bool]:
    """A lock that the system lets go of when the program ends, also when it is killed."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a") as file:
        try:
            fcntl.flock(file, mode)
        except BlockingIOError:
            yield False
            return
        yield True


class Cache:
    """A folder of downloads from one server. `links` is "symlink", or "copy" where links are not allowed."""

    def __init__(self, folder: str | os.PathLike, url: str | None = None, links: str = "symlink", timeout: float = 30) -> None:  # fmt: skip
        if links not in ("symlink", "copy"):
            raise ValueError('links has to be "symlink" or "copy"')
        self.folder = Path(folder).expanduser()
        self.url = url.rstrip("/") if url else None
        self.links, self.timeout = links, timeout
        self.blobs = self.folder / "blobs"

    def fetch(self, repo: str, path: str, revision: str = "main") -> Path:
        """The path of one file of a version, downloaded if it is not there yet."""
        commit, files = self.resolve(repo, revision)
        if path not in files:
            raise FileNotFoundError(f"{repo}@{commit[:8]} has no file {path!r}")
        return self._get(repo, commit, path, files[path])

    def snapshot(self, repo: str, revision: str = "main") -> Path:
        """The folder of a whole version, with every file in it."""
        commit, files = self.resolve(repo, revision)
        for path, meta in files.items():
            self._get(repo, commit, path, meta)
        folder = self.folder / _repo_folder(repo) / "snapshots" / commit
        with _lock(self.folder / ".lock", fcntl.LOCK_SH):  # `prune` cannot delete the folder now
            folder.mkdir(parents=True, exist_ok=True)
        return folder

    def resolve(self, repo: str, revision: str = "main") -> tuple[str, dict[str, dict[str, Any]]]:
        """The commit of a branch, and its list of files. A commit that is in the cache needs no server. If the
        server cannot be reached, a branch means the commit it had the last time."""
        home = self.folder / _repo_folder(repo)
        _revision(revision)
        if COMMIT.fullmatch(revision) and (home / "commits" / f"{revision}.json").exists():
            return revision, self._listing(home, revision)
        problem: Exception | None = None
        if self.url:
            try:
                return self._ask(home, repo, revision)
            except urllib.error.HTTPError as error:
                if error.code == 404:
                    raise LookupError(f"the server has no {repo}@{revision}") from None
                problem = error
            except (OSError, TimeoutError) as error:  # URLError is an OSError
                problem = error
        ref = home / "refs" / revision
        if ref.exists():
            commit = ref.read_text().strip()
            return commit, self._listing(home, commit)
        raise ConnectionError(f"cannot reach the server ({problem}), and {repo}@{revision} is not in the cache")  # fmt: skip

    def _ask(self, home: Path, repo: str, revision: str) -> tuple[str, dict[str, dict[str, Any]]]:
        address = f"{self.url}/api/{_repo_folder(repo)}/{urllib.parse.quote(revision)}"
        with urllib.request.urlopen(address, timeout=self.timeout) as answer:
            data = answer.read(MAX_LISTING + 1)
        if len(data) > MAX_LISTING:
            raise ValueError("the list of files is too large")
        try:
            reply = json.loads(data)
            commit, files = reply["commit"], _checked(reply["files"])
        except (KeyError, TypeError, json.JSONDecodeError):
            raise ValueError("the list of files is damaged") from None
        if not isinstance(commit, str) or commit != _commit_of(files):
            raise ValueError("the commit does not belong to its list of files")
        if not (home / "commits" / f"{commit}.json").exists():
            _write(home / "commits" / f"{commit}.json", _canonical(files))
        if revision != commit:
            _write(home / "refs" / revision, commit.encode())
        return commit, files

    def _listing(self, home: Path, commit: str) -> dict[str, dict[str, Any]]:
        if not COMMIT.fullmatch(commit):
            raise ValueError("a ref in the cache is damaged")
        files = _checked(json.loads((home / "commits" / f"{commit}.json").read_bytes())["files"])
        if _commit_of(files) != commit:
            raise ValueError(f"the list of commit {commit} in the cache is damaged")
        return files

    def _get(self, repo: str, commit: str, path: str, meta: dict[str, Any]) -> Path:
        target = self.folder / _repo_folder(repo) / "snapshots" / commit / _file_path(path)
        blob = self.blobs / meta["sha256"]
        while True:
            if target.exists():  # A link only exists once its blob is complete.
                return target
            if not blob.exists():
                self._download(meta["sha256"], meta["size"])
            with _lock(self.folder / ".lock", fcntl.LOCK_SH):  # `prune` cannot delete the blob now
                if blob.exists():
                    self._link(blob, target)
                    return target

    def _download(self, sha: str, size: int) -> None:
        """One program downloads, the others wait. The download goes into a part that a stopped program leaves
        behind, and the next one continues it. Only checked bytes become a blob."""
        if not self.url:
            raise ConnectionError(f"blob {sha[:12]} is not in the cache, and there is no server")
        with _lock(self.blobs / f"{sha}.lock", fcntl.LOCK_EX):
            blob, part = self.blobs / sha, self.blobs / f"{sha}.incomplete"
            if blob.exists():
                return
            for _ in range(2):
                have = part.stat().st_size if part.exists() else 0
                if have > size:
                    part.unlink()
                    have = 0
                if have < size or not part.exists():
                    self._receive(sha, part, have, size)
                if _sha256(part) == sha:
                    os.replace(part, blob)
                    return
                part.unlink()  # wrong bytes: once more from the start
            raise ValueError(f"the server sent wrong bytes for {sha[:12]}")

    def _receive(self, sha: str, part: Path, have: int, size: int) -> None:
        headers = {"Range": f"bytes={have}-"} if have else {}
        request = urllib.request.Request(f"{self.url}/objects/{sha}", headers=headers)
        with urllib.request.urlopen(request, timeout=self.timeout) as answer:
            if have and answer.status != 206:
                have = 0  # The server sends everything again.
            with open(part, "ab" if have else "wb") as file:
                left = size - have
                while left > 0:
                    block = answer.read(min(BLOCK, left))
                    if not block:
                        break
                    file.write(block)
                    left -= len(block)
                file.flush()
                os.fsync(file.fileno())
        if left > 0:
            raise ConnectionError(f"the download of {sha[:12]} stopped, the next one continues it")

    def _link(self, blob: Path, target: Path) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        other = target.with_name(f".{target.name}.{os.getpid()}.{threading.get_ident()}.tmp")
        if self.links == "symlink":
            os.symlink(os.path.relpath(blob, target.parent), other)
        else:
            shutil.copyfile(blob, other)
        os.replace(other, target)

    def scan(self) -> dict[str, Any]:
        """What is in the cache: the repositories with their refs and versions, and the blobs. A blob that no
        version uses is "unused". Parts of downloads that stopped are "incomplete"."""
        repos: dict[str, Any] = {}
        used: set[str] = set()
        for home in sorted(p for p in self.folder.glob("*") if p.is_dir() and p.name != "blobs"):
            refs = {p.name: p.read_text().strip() for p in sorted((home / "refs").glob("*")) if not p.name.startswith(".")}  # fmt: skip
            versions = {}
            for snap in sorted((home / "snapshots").glob("*")):
                files = self._listing(home, snap.name)
                present = [p for p in files if (snap / p).exists() or (snap / p).is_symlink()]
                used |= {files[p]["sha256"] for p in present}
                versions[snap.name] = {"files": len(present), "of": len(files), "bytes": sum(files[p]["size"] for p in present)}  # fmt: skip
            repos[home.name.replace("--", "/")] = {"refs": refs, "versions": versions}
        blobs = _sizes(p for p in self.blobs.glob("*") if SHA.fullmatch(p.name))
        parts = _sizes(self.blobs.glob("*.incomplete"))
        return {
            "repos": repos,
            "blobs": len(blobs),
            "bytes": sum(blobs.values()),
            "unused": sorted(set(blobs) - used),
            "incomplete": sum(parts.values()),
        }

    def prune(self, keep: Callable[[str, str, list[str]], bool] | None = None) -> int:
        """Deletes versions and what only they needed, and parts of downloads that nobody continues. By
        default a version stays if a branch points to it. `keep(repo, commit, branches)` can decide instead.
        Returns the number of bytes that became free."""
        keep = keep or (lambda repo, commit, branches: bool(branches))
        freed = 0
        with _lock(self.folder / ".lock", fcntl.LOCK_EX):
            for repo, info in self.scan()["repos"].items():
                home = self.folder / _repo_folder(repo)
                for commit in info["versions"]:
                    branches = [b for b, c in info["refs"].items() if c == commit]
                    if not keep(repo, commit, branches):
                        if self.links == "copy":
                            freed += sum(p.stat().st_size for p in (home / "snapshots" / commit).rglob("*") if p.is_file())  # fmt: skip
                        shutil.rmtree(home / "snapshots" / commit)
            report = self.scan()
            for sha in report["unused"]:
                with _lock(self.blobs / f"{sha}.lock", fcntl.LOCK_EX | fcntl.LOCK_NB) as free:
                    if free:
                        freed += (self.blobs / sha).stat().st_size
                        (self.blobs / sha).unlink()
            for part in self.blobs.glob("*.incomplete"):
                with _lock(self.blobs / part.name.replace(".incomplete", ".lock"), fcntl.LOCK_EX | fcntl.LOCK_NB) as free:  # fmt: skip
                    if free and part.exists():
                        freed += part.stat().st_size
                        part.unlink()
            for other in self.folder.rglob(".*.tmp"):
                # Left by a program that was stopped, unless it just got its real name.
                with contextlib.suppress(FileNotFoundError):
                    if time.time() - other.lstat().st_mtime > 3600:
                        other.unlink()
        return freed


# A small server, for the tests, the benchmark and to try things out.


def publish(root: str | os.PathLike, repo: str, files: dict[str, bytes], branch: str = "main") -> str:  # fmt: skip
    """Stores a version of a repository on the server side, and points a branch to it. Returns the commit."""
    root = Path(root)
    listing = {}
    for path, data in sorted(files.items()):
        sha = hashlib.sha256(data).hexdigest()
        if not (root / "objects" / sha).exists():
            _write(root / "objects" / sha, data)
        listing[_file_path(path)] = {"sha256": sha, "size": len(data)}
    commit = _commit_of(_checked(listing))
    home = root / _repo_folder(repo)
    _write(home / "commits" / f"{commit}.json", _canonical(listing))
    _write(home / "refs" / _revision(branch), commit.encode())
    return commit


class Server:
    """Serves what `publish` stored, with ranges for downloads that continue. `rate` limits the bytes per
    second of each download. `sent` counts the bytes of all files that went out."""

    def __init__(self, root: str | os.PathLike, rate: float | None = None) -> None:
        self.root, self.rate, self.sent = Path(root), rate, 0
        self.counting = threading.Lock()
        server = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args: object) -> None:
                pass

            def do_GET(self) -> None:
                parts = self.path.split("/")
                try:
                    if len(parts) == 4 and parts[1] == "api":
                        self._listing(parts[2], urllib.parse.unquote(parts[3]))
                    elif len(parts) == 3 and parts[1] == "objects" and SHA.fullmatch(parts[2]):
                        self._object(server.root / "objects" / parts[2])
                    else:
                        self.send_error(404)
                except (FileNotFoundError, ValueError):
                    self.send_error(404)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def _listing(self, folder: str, revision: str) -> None:
                home = server.root / folder.replace("/", "")
                commit = revision if COMMIT.fullmatch(revision) else (home / "refs" / _revision(revision)).read_text()  # fmt: skip
                files = json.loads((home / "commits" / f"{commit}.json").read_bytes())["files"]
                self._send(200, json.dumps({"commit": commit, "files": files}).encode())

            def _object(self, path: Path) -> None:
                size = path.stat().st_size
                start = 0
                if match := re.fullmatch(r"bytes=(\d+)-", self.headers.get("Range", "")):
                    start = min(int(match[1]), size)
                self.send_response(206 if start else 200)
                if start:
                    self.send_header("Content-Range", f"bytes {start}-{size - 1}/{size}")
                self.send_header("Content-Length", str(size - start))
                self.end_headers()
                with open(path, "rb") as file:
                    file.seek(start)
                    begin = time.perf_counter()
                    done = 0
                    while block := file.read(BLOCK):
                        self.wfile.write(block)
                        done += len(block)
                        with server.counting:
                            server.sent += len(block)
                        if server.rate:
                            time.sleep(max(0.0, done / server.rate - (time.perf_counter() - begin)))

            def _send(self, code: int, body: bytes) -> None:
                self.send_response(code)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.http.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.http.server_address[1]}"
        self.thread = threading.Thread(target=self.http.serve_forever, daemon=True)

    def __enter__(self) -> Server:  # noqa: PYI034
        self.thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.http.shutdown()
        self.http.server_close()
