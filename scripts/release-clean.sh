#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Reset local release staging directories while protecting active prepublish locks.
set -euo pipefail

normalize_stage_path() {
    local raw="$1"
    local p="$raw"
    while [[ "$p" == */ || "$p" == */. ]]; do
        if [[ "$p" == */. ]]; then
            p="${p%/.}"
        else
            p="${p%/}"
        fi
    done
    if [[ -z "$p" || "$p" == "/" || "$p" == "." || "$p" == ".." || "$p" == */.. ]]; then
        echo "❌ Refusing unsafe staging path: $raw" >&2
        exit 1
    fi
    printf '%s\n' "$p"
}

dist_release="$(normalize_stage_path "${1:-dist/release}")"
dist_published="$(normalize_stage_path "${2:-dist/published}")"
lock_path="${dist_release}.prepublish.lock"
record_path="${dist_release}.prepublish.json"
archive_dir="$(dirname "$dist_release")/prepublish-archive"
clean_lock="${GONIMBUS_RELEASE_CLEAN_LOCK:-0}"
current_tag="${GONIMBUS_RELEASE_TAG:-}"

# Fail closed before any mutation if any deletion target equals or overlaps
# the archive directory or protected sidecar files (lexical or realpath),
# or if either anchor sidecar is a directory or symlink.
python3 -I - "$dist_release" "$dist_published" "$archive_dir" "$lock_path" "$record_path" "${dist_release}.anchor" "${dist_published}.anchor" << 'PY'
import os, stat, sys

raw_paths = sys.argv[1:]
abs_paths = [os.path.abspath(p) for p in raw_paths]
real_paths = [os.path.realpath(p) for p in raw_paths]

for label, raw in (("dist_release.anchor", raw_paths[5]), ("dist_published.anchor", raw_paths[6])):
    try:
        st = os.lstat(raw)
    except FileNotFoundError:
        continue
    if stat.S_ISLNK(st.st_mode) or stat.S_ISDIR(st.st_mode):
        raise SystemExit(f"refusing non-regular anchor sidecar: {label} ({raw})")

def contains(parent: str, child: str) -> bool:
    return child == parent or child.startswith(parent + os.sep)

for mode, paths in (("lexical", abs_paths), ("realpath", real_paths)):
    dist_rel, dist_pub, arch, lock_p, rec_p, rel_anc, pub_anc = paths
    for label, target in (
        ("dist_release", dist_rel),
        ("dist_published", dist_pub),
        ("dist_release.anchor", rel_anc),
        ("dist_published.anchor", pub_anc),
    ):
        for prot_label, prot in (
            ("archive_dir", arch),
            ("prepublish_lock", lock_p),
            ("prepublish_record", rec_p),
        ):
            if contains(target, prot) or contains(prot, target):
                raise SystemExit(f"refusing overlapping paths ({mode}): {label} ({target}) overlaps {prot_label} ({prot})")
    if contains(dist_rel, pub_anc) or contains(dist_pub, rel_anc):
        raise SystemExit(f"refusing overlapping paths ({mode}): staging directory contains sibling anchor")
PY

if [[ -L "$lock_path" ]]; then
    echo "❌ Refusing to clean: prepublish lock is a symlink ($lock_path)" >&2
    exit 1
fi

if [[ -e "$lock_path" ]]; then
    if [[ "$clean_lock" != "1" ]]; then
        echo "❌ Refusing to clean while prepublish lock exists: $lock_path" >&2
        echo "   If that release is already published and you are starting a new release," >&2
        echo "   set GONIMBUS_RELEASE_TAG=<new-tag> and run: make release-clean GONIMBUS_RELEASE_CLEAN_LOCK=1" >&2
        exit 1
    fi
    if [[ -z "$current_tag" ]]; then
        echo "❌ Refusing to clear prepublish lock without GONIMBUS_RELEASE_TAG set ($lock_path)" >&2
        exit 1
    fi

    # Strictly parse lock JSON (single JSON object), validate tag, and archive
    # default record plus any custom record inside staging before unlinking lock.
    python3 -I - "$lock_path" "$record_path" "$archive_dir" "$current_tag" "$dist_release" "$dist_published" << 'PY'
import datetime, errno, json, os, pathlib, re, stat, sys

lock_path = pathlib.Path(sys.argv[1])
default_rec = pathlib.Path(sys.argv[2])
archive_dir = pathlib.Path(sys.argv[3])
current_tag = sys.argv[4]
dist_rel = sys.argv[5]
dist_pub = sys.argv[6]

lfd = os.open(lock_path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
try:
    st_lock = os.fstat(lfd)
    if not stat.S_ISREG(st_lock.st_mode):
        raise SystemExit(f"prepublish lock is not a regular file: {lock_path}")
    with os.fdopen(lfd, "rb") as lfh:
        raw_lock = lfh.read()
except Exception:
    try:
        os.close(lfd)
    except OSError:
        pass
    raise

try:
    lock_obj = json.loads(raw_lock.decode("utf-8"))
except Exception as exc:
    raise SystemExit(f"refusing to clear malformed prepublish lock ({lock_path}): {exc}")

if not isinstance(lock_obj, dict):
    raise SystemExit(f"refusing to clear non-object prepublish lock ({lock_path})")

lock_tag = lock_obj.get("tag")
if not isinstance(lock_tag, str) or not lock_tag:
    raise SystemExit(f"refusing to clear prepublish lock with missing/invalid tag ({lock_path})")

if lock_tag == current_tag:
    raise SystemExit(f"refusing to clear prepublish lock for active tag ({lock_path}, tag={lock_tag})")

if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+([-.][A-Za-z0-9]+)*", lock_tag):
    raise SystemExit(f"refusing to clear prepublish lock with unsafe tag format: {lock_tag}")

def contains(parent: str, child: str) -> bool:
    return child == parent or child.startswith(parent + os.sep)

to_archive: list[pathlib.Path] = []
seen_real: set[str] = set()

def maybe_queue(p: pathlib.Path) -> None:
    if p.is_symlink():
        raise SystemExit(f"refusing to archive symlink prepublish record: {p}")
    if not p.exists():
        return
    rp = os.path.realpath(p)
    if rp not in seen_real:
        seen_real.add(rp)
        to_archive.append(p)

maybe_queue(default_rec)

rec_field = lock_obj.get("record")
if rec_field is not None:
    if not isinstance(rec_field, str) or not rec_field.strip():
        raise SystemExit(f"refusing to clear prepublish lock with invalid record field ({lock_path})")
    custom_rec = pathlib.Path(rec_field)
    if custom_rec.is_symlink() or custom_rec.exists():
        c_real = os.path.realpath(custom_rec)
        in_staging = False
        for stage in (dist_rel, dist_pub):
            if contains(os.path.realpath(stage), c_real):
                in_staging = True
                break
        if in_staging:
            maybe_queue(pathlib.Path(c_real))

if to_archive:
    if archive_dir.is_symlink():
        raise SystemExit(f"refusing to archive through symlink dir: {archive_dir}")
    archive_dir.mkdir(parents=True, exist_ok=True)
    st_dir = os.lstat(archive_dir)
    if not stat.S_ISDIR(st_dir.st_mode) or stat.S_ISLNK(st_dir.st_mode):
        raise SystemExit(f"archive path is not a regular directory: {archive_dir}")

    dir_fd = os.open(archive_dir, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0))
    try:
        ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        for rec_p in to_archive:
            rec_parent_fd = os.open(rec_p.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0))
            try:
                rfd = os.open(rec_p.name, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0), dir_fd=rec_parent_fd)
                try:
                    st_rec = os.fstat(rfd)
                    if not stat.S_ISREG(st_rec.st_mode):
                        raise SystemExit(f"prepublish record is not a regular file: {rec_p}")
                    with os.fdopen(rfd, "rb") as rfh:
                        data = rfh.read()
                except Exception:
                    try:
                        os.close(rfd)
                    except OSError:
                        pass
                    raise
                base = f"{rec_p.name}.{lock_tag}"
                candidates = [base, f"{base}.{ts}"] + [f"{base}.{ts}.{i}" for i in range(1, 100)]
                chosen = None
                for name in candidates:
                    try:
                        wfd = os.open(name, flags, 0o600, dir_fd=dir_fd)
                    except FileExistsError:
                        continue
                    except OSError as exc:
                        if exc.errno in (errno.EEXIST, errno.EISDIR, errno.ELOOP):
                            continue
                        raise
                    try:
                        with os.fdopen(wfd, "wb") as wfh:
                            wfh.write(data)
                            wfh.flush()
                            os.fsync(wfh.fileno())
                    except Exception:
                        try:
                            os.unlink(name, dir_fd=dir_fd)
                        except OSError:
                            pass
                        raise
                    chosen = name
                    break
                if chosen is None:
                    raise SystemExit("could not reserve unique archive filename")
                os.fsync(dir_fd)
                os.unlink(rec_p.name, dir_fd=rec_parent_fd)
                print(f"ℹ️  Archived prior prepublish record to {archive_dir / chosen}")
            finally:
                os.close(rec_parent_fd)
    finally:
        os.close(dir_fd)

st_now = os.lstat(lock_path)
if (st_now.st_dev, st_now.st_ino) != (st_lock.st_dev, st_lock.st_ino):
    raise SystemExit(f"refusing to unlink prepublish lock replaced during cleanup: {lock_path}")
os.unlink(lock_path)
PY
fi

rm -f "${dist_release}.anchor" "${dist_published}.anchor"
rm -rf "$dist_release" "$dist_published"
mkdir -p "$dist_release"
echo "✅ Cleaned $dist_release and $dist_published"
