# download-cache

[![tests](https://github.com/solomonriaz/download-cache/actions/workflows/tests.yml/badge.svg)](https://github.com/solomonriaz/download-cache/actions/workflows/tests.yml)

A download cache that stores each file once, and stays whole when programs share it or stop halfway. When eight programs want the same 20 MB at the same moment, the server sends 20.0 MB, and not 159.0 MB. When five programs in a row are killed during a 50 MB download and a sixth one finishes it, the server sends 50.1 MB in all. Starting from the beginning each time costs 166.9 to 180.2 MB.

```python
import tempfile
from pathlib import Path

from blobcache import Cache, Server, publish

root = Path(tempfile.mkdtemp())
readme = {"README.md": b"# Data\n"}
first = publish(root / "server", "team/data", {"train.csv": b"a,b\n1,2\n", **readme})
publish(root / "server", "team/data", {"train.csv": b"a,b\n1,2\n3,4\n", **readme})

with Server(root / "server") as server:
    cache = Cache(root / "cache", server.url)
    print(cache.fetch("team/data", "train.csv").read_text(), end="")
    print(cache.fetch("team/data", "train.csv", first).read_text(), end="")
    cache.snapshot("team/data")
    report = cache.scan()
    versions = report["repos"]["team/data"]["versions"]
    print(report["blobs"], "files stored for", len(versions), "versions")

print(Cache(root / "cache").fetch("team/data", "README.md").read_text(), end="")  # no server needed
```

```
a,b
1,2
3,4
a,b
1,2
3 files stored for 2 versions
# Data
```

## Inspired by Hugging Face

Everyone who uses the Hugging Face Hub from Python has its cache on their disk. The [guide to the cache](https://huggingface.co/docs/huggingface_hub/guides/manage-cache) explains its shape: each file is stored once under its hash in `blobs`, each version is a folder of links in `snapshots`, and `refs` remembers which commit a branch pointed to. It also describes `.incomplete` files and how to clean up. I rebuilt this shape to find out what it takes to keep it whole when several programs use it at once, when they are killed, and when one of them deletes old versions while others read. The server and its protocol here are my own, and much simpler than the Hub's. This is an independent project. It is not affiliated with Hugging Face.

## How it works

```
cache/
  blobs/<SHA-256 of each file>
  team--data/refs/main                      the commit that main pointed to the last time
  team--data/commits/<commit>.json          the list of files of a commit
  team--data/snapshots/<commit>/train.csv   a link to ../../../blobs/<SHA-256>
```

- **Names that can be checked.** A commit is named after the SHA-256 of its list of files, so the cache can check a list that comes from the server. Every file is checked against its SHA-256 before it gets its name in `blobs`.
- **One download for everyone.** Before a program downloads a file, it locks a small lock file next to it. The others wait for the lock, and then find the file there. The system lets go of a lock when its program ends, also when it is killed.
- **Stopping halfway.** A download goes into `<SHA-256>.incomplete`. The next program asks the server only for the rest (an HTTP range) and checks the whole file at the end. Wrong bytes are thrown away, and the file comes once more.
- **All or nothing.** Every file and every link is written under another name first and then renamed, which the system does in one step. A reader sees either nothing or the complete thing.
- **Deleting old versions.** `prune` deletes the versions that no branch points to, the blobs that no remaining version uses, and parts of downloads that nobody continues. While it runs, no program can link to a blob (a shared lock for linking, an exclusive one for pruning). So a link never points to a blob that is gone. A program whose blob was deleted before it could link to it downloads it again.
- **Without a server.** A commit that is in the cache needs no server at all. A branch name means the commit it had the last time.
- **Names from outside.** Repository names and file paths come from users and servers. Anything that could leave the cache folder, such as `..` or a path that starts with `/`, is refused.

## Results

From `results.json`, written by `python benchmark.py` (about 35 seconds). The server runs on the same computer, and each download is limited to 50 MB per second unless the text says otherwise.

**Eight programs at once,** each wanting the same 20 files of 1 MB:

| Cache | MB sent | Seconds | Programs that failed |
| --- | --- | --- | --- |
| A cache without locks | 159.0 | 0.61 | 0 |
| blobcache | 20.0 | 0.61 | 0 |

The cache without locks downloads into a part of its own in each program and renames it at the end. So it stays correct, but every program downloads everything.

**Killed programs.** A file of 50 MB takes about a second. Five programs are killed one after the other at a random moment, and then a sixth one finishes. After each kill, every blob and every link is checked.

|  | Run 1 | Run 2 | Run 3 |
| --- | --- | --- | --- |
| MB sent, continuing | 50.1 | 50.1 | 50.1 |
| MB sent, from the start each time | 175.9 | 166.9 | 180.2 |

**Space.** Ten versions of 20 files of 1 MB, where each version changes two files (200.0 MB in all):

| Links | MB on disk | MB freed when only the last version is kept |
| --- | --- | --- |
| symlink | 38.0 | 18.0 |
| copy | 238.0 | 198.0 |

**Speed.** A first download of 200 MB without a limit: 784 MB per second, with the hash. A file that is already in the cache comes 2,170 times per second by branch, because each time the server is asked for the commit, and 25,112 times per second by commit.

## Where it fails

- **Copies save nothing.** In "copy" mode every version holds a copy of every file, so the cache needs more space than the versions themselves (238.0 MB for 200.0 MB of versions).
- **A branch costs a question.** A fetch by branch name asks the server for its commit, which makes it more than ten times slower than a fetch by commit.
- **One computer.** The locks are `flock` locks. They do not hold across computers on a network drive such as NFS.
- **One server per folder.** Repositories with the same name on two servers would mix in one cache folder.
- **Kills are not power cuts.** A killed program keeps what it wrote. Files are synced before they get their names, but a power cut in the middle of a rename was not tested.

## Run it

```
git clone https://github.com/solomonriaz/download-cache
cd download-cache
pip install -e ".[dev]"
pytest
python benchmark.py
```

## Limitations

- Linux and macOS, because of `fcntl.flock`.
- The server is for tests and examples. It has no logins and no HTTPS.
- A repository name has one or two parts, like `team/data`.
- Empty `.lock` files stay in `blobs`.

## License

MIT, for the code in this repository.
