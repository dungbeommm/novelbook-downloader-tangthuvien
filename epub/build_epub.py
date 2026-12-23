#!/usr/bin/env python3
"""Đóng epub song song cho KhoTruyen/DaXong (NovelBook_TruyenCloud)
-> DaXong/ trong bucket riêng uri410/NovelBook_Epub (chuyển hẳn 2026-12-23).

Young chốt 2026-12-23: epub song song, GIỮ NGUYÊN txt/info/cover nguồn.
Không đóng DangRa hàng loạt. Workflow riêng (epub.yml), không sửa
auto_update.py. Diff dựa trên state epub (_catalog_epub/) + tín hiệu
downloaded/mode trong _catalog_auto/state.json.gz của Auto Update:
truyện mới vào DaXong hoặc downloaded đổi (bù chương) thì đóng/đóng lại.

Lệnh:
  plan    --mode test|full|diff [--shards N] [--limit N] [--folders "A;B"]
  build   --shard K --max-minutes M [--workers W]
  catalog (gộp progress -> state + epub-catalog.json ở gốc NovelBook_Epub)
"""
import argparse
import base64
import gzip
import hashlib
import html
import json
import os
import re
import shutil
import sys
import tempfile
import threading
import time
import unicodedata
import urllib.parse
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import requests

SRC_BUCKET = "uri410/NovelBook_TruyenCloud"  # txt/info/cover + state Auto Update
EPUB_BUCKET = "uri410/NovelBook_Epub"      # epub + catalog + state epub
DAXONG = "KhoTruyen/DaXong"
EPUB_DIR = "DaXong"
CATALOG_REL = "epub-catalog.json"
STATE_DIR = "_catalog_epub"
STATE_REL = f"{STATE_DIR}/state.json.gz"
PLAN_REL = f"{STATE_DIR}/plan.json.gz"
AUTO_STATE_REL = "_catalog_auto/state.json.gz"
DEFAULT_COVER_REL = "KhoTruyen/_ext_index/default-cover.png"
TOKEN = os.environ.get("HF_TOKEN", "").strip()

_print_lock = threading.Lock()


def log(msg):
    with _print_lock:
        print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] {msg}",
              flush=True)


def now_iso():
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------- bucket IO
class Bucket:
    def __init__(self, bucket_id):
        self.bucket_id = bucket_id
        if not TOKEN:
            raise SystemExit("HF_TOKEN env var is required (repo secret).")
        from huggingface_hub import HfApi
        self.api = HfApi(token=TOKEN)
        self.session = requests.Session()
        self.session.headers["Authorization"] = f"Bearer {TOKEN}"

    def tree(self, prefix, recursive=False):
        """Liệt kê tree API limit=1000 + cursor (sort=path)."""
        out, cursor = [], None
        url = (f"https://huggingface.co/api/buckets/{self.bucket_id}/tree/"
               + urllib.parse.quote(prefix, safe="/"))
        while True:
            params = {"limit": 1000, "recursive": str(recursive).lower(),
                      "sort": "path"}
            if cursor:
                params["cursor"] = cursor
            for attempt in range(4):
                try:
                    r = self.session.get(url, params=params, timeout=60)
                    if r.status_code == 429:
                        wait = 20 * (attempt + 1)
                        log(f"tree 429, chờ {wait}s ({prefix[:60]})")
                        time.sleep(wait)
                        continue
                    r.raise_for_status()
                    entries = r.json()
                    break
                except Exception as e:
                    if attempt == 3:
                        raise
                    log(f"tree lỗi {e}, thử lại {attempt + 1}")
                    time.sleep(5 * (attempt + 1))
            if not entries:
                break
            out.extend(entries)
            if len(entries) < 1000:
                break
            cursor = base64.b64encode(json.dumps(
                {"path": entries[-1]["path"]}).encode()).decode()
        return out

    def list_folders(self, prefix):
        base = prefix.rstrip("/") + "/"
        return [e["path"][len(base):] for e in self.tree(prefix, False)
                if e.get("type") == "directory"
                and e["path"].startswith(base)
                and "/" not in e["path"][len(base):]]

    def list_files(self, prefix):
        base = prefix.rstrip("/") + "/"
        return [e for e in self.tree(prefix, True)
                if e.get("type") == "file" and e["path"].startswith(base)]

    def download(self, pairs):
        """pairs: [(remote, local_path)] batch xet download."""
        if pairs:
            self.api.download_bucket_files(
                self.bucket_id, [(r, str(l)) for r, l in pairs])

    def read_bytes(self, rel):
        tmp = Path(tempfile.mkdtemp()) / "x.bin"
        try:
            self.api.download_bucket_files(self.bucket_id, [(rel, str(tmp))],
                                           raise_on_missing_files=True)
            return tmp.read_bytes()
        except Exception:
            return None
        finally:
            shutil.rmtree(tmp.parent, ignore_errors=True)

    def read_json_gz(self, rel):
        raw = self.read_bytes(rel)
        if not raw:
            return None
        try:
            return json.loads(gzip.decompress(raw).decode("utf-8"))
        except Exception as e:
            log(f"đọc {rel} lỗi: {e}")
            return None

    def upload(self, adds):
        """adds: [(local_path_or_bytes, remote)] batch, retry 429/lỗi mạng."""
        from huggingface_hub import batch_bucket_files
        for attempt in range(4):
            try:
                batch_bucket_files(self.bucket_id, add=adds, token=TOKEN)
                return
            except Exception as e:
                msg = str(e)
                if attempt == 3:
                    raise
                wait = 30 * (attempt + 1) if "429" in msg else 10 * (attempt + 1)
                log(f"upload lỗi lần {attempt + 1}: {msg[:200]}; chờ {wait}s")
                time.sleep(wait)

    def write_json(self, rel, obj, gz=False):
        data = json.dumps(obj, ensure_ascii=False,
                          separators=(",", ":")).encode("utf-8")
        if gz:
            data = gzip.compress(data, compresslevel=6)
        self.upload([(data, rel)])

    def bucket_info(self):
        try:
            info = self.api.bucket_info(self.bucket_id)
            return {"total_files": getattr(info, "total_files", None)
                    or getattr(info, "totalFiles", None),
                    "size": getattr(info, "size", None)}
        except Exception as e:
            log(f"bucket_info lỗi: {e}")
            return {}


# ---------------------------------------------------------------- state
def load_merged_state(bucket):
    """state.json.gz + mọi progress-shard*.json; entry mới hơn (built_at) thắng."""
    stories = {}
    state = bucket.read_json_gz(STATE_REL)
    if state and isinstance(state.get("stories"), dict):
        stories.update(state["stories"])
    try:
        progress_files = [e["path"] for e in bucket.list_files(STATE_DIR)
                          if "/progress-" in e["path"]
                          and e["path"].endswith(".json")]
    except Exception as e:
        log(f"list progress lỗi: {e}")
        progress_files = []
    if progress_files:
        tmpdir = Path(tempfile.mkdtemp())
        pairs = [(rel, tmpdir / f"{i}.json")
                 for i, rel in enumerate(progress_files)]
        try:
            bucket.download(pairs)
            for _, local in pairs:
                try:
                    data = json.loads(local.read_text(encoding="utf-8"))
                except Exception:
                    continue
                for folder, entry in (data.get("stories") or {}).items():
                    old = stories.get(folder)
                    if not old or (entry.get("built_at") or "") >= \
                            (old.get("built_at") or ""):
                        stories[folder] = entry
        except Exception as e:
            log(f"đọc progress lỗi: {e}")
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)
    return stories


def load_auto_map(bucket):
    """folder -> {downloaded, mode} từ state Auto Update (chỉ đọc)."""
    state = bucket.read_json_gz(AUTO_STATE_REL)
    out = {}
    if not state:
        return out
    for entry in (state.get("stories") or {}).values():
        folder, mode = entry.get("folder"), entry.get("mode")
        if folder and mode == "DaXong" and not entry.get("banned"):
            out[folder] = {"downloaded": entry.get("downloaded"),
                           "modified": entry.get("modified")}
    return out


# ---------------------------------------------------------------- naming
_BAD = re.compile(r'[/\\:*?"<>|\x00-\x1f]')


def sanitize_name(s):
    s = _BAD.sub("", unicodedata.normalize("NFC", s or ""))
    s = re.sub(r"\s+", " ", s).strip().strip(".")
    return s


def epub_filename(title, author, folder, claimed):
    """<Tên> - <Tác giả>.epub, <=255 byte; trùng tên (claimed: name->folder
    của truyện khác) thì thêm hậu tố hash ổn định của folder."""
    base = sanitize_name(title) or sanitize_name(folder)
    author = sanitize_name(author)
    if author:
        base = f"{base} - {author}"

    def fit(b, suffix=""):
        name = b + suffix + ".epub"
        while len(name.encode("utf-8")) > 255 and b:
            b = b[:-1].rstrip()
            name = b + suffix + ".epub"
        return name

    name = fit(base)
    if name in claimed and claimed[name] != folder:
        h = hashlib.sha1(folder.encode("utf-8")).hexdigest()[:6]
        name = fit(base, f" [{h}]")
    return name


# ---------------------------------------------------------------- epub build
def esc(s):
    return html.escape(s or "", quote=True)


def build_epub_file(out_path, title, author, description, folder,
                    chapter_titles, chapter_texts, cover_bytes):
    manifest = "".join(
        f'<item id="c{i}" href="chap{i}.xhtml" '
        f'media-type="application/xhtml+xml"/>'
        for i in range(len(chapter_texts)))
    spine = "".join(f'<itemref idref="c{i}"/>'
                    for i in range(len(chapter_texts)))
    nav = "".join(
        f'<li><a href="chap{i}.xhtml">{esc(t)}</a></li>'
        for i, t in enumerate(chapter_titles))
    uid = "urn:novelbook:" + hashlib.sha1(
        folder.encode("utf-8")).hexdigest()
    cover_meta = ('<meta name="cover" content="cover-img"/>'
                  if cover_bytes else "")
    cover_item = ('<item id="cover-img" href="cover.png" '
                  'media-type="image/png" properties="cover-image"/>'
                  if cover_bytes else "")
    opf = f'''<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0" unique-identifier="uid">
<metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
<dc:identifier id="uid">{uid}</dc:identifier>
<dc:title>{esc(title)}</dc:title>
<dc:creator>{esc(author)}</dc:creator>
<dc:language>vi</dc:language>
<dc:description>{esc(description)}</dc:description>
{cover_meta}</metadata>
<manifest><item id="nav" href="nav.xhtml" media-type="application/xhtml+xml" properties="nav"/>
{cover_item}{manifest}</manifest>
<spine>{spine}</spine></package>'''
    with zipfile.ZipFile(out_path, "w") as z:
        z.writestr("mimetype", "application/epub+zip",
                   compress_type=zipfile.ZIP_STORED)
        z.writestr("META-INF/container.xml",
                   '<?xml version="1.0"?>'
                   '<container version="1.0" '
                   'xmlns="urn:oasis:names:tc:opendocument:xmlns:container">'
                   '<rootfiles><rootfile full-path="OEBPS/content.opf" '
                   'media-type="application/oebps-package+xml"/>'
                   '</rootfiles></container>',
                   compress_type=zipfile.ZIP_DEFLATED)
        z.writestr("OEBPS/content.opf", opf,
                   compress_type=zipfile.ZIP_DEFLATED)
        z.writestr("OEBPS/nav.xhtml",
                   '<html xmlns="http://www.w3.org/1999/xhtml" '
                   'xmlns:epub="http://www.idpf.org/2007/ops">'
                   f'<head><title>Mục lục</title></head><body>'
                   f'<nav epub:type="toc"><h1>{esc(title)}</h1>'
                   f'<ol>{nav}</ol></nav></body></html>',
                   compress_type=zipfile.ZIP_DEFLATED)
        if cover_bytes:
            z.writestr("OEBPS/cover.png", cover_bytes,
                       compress_type=zipfile.ZIP_DEFLATED)
        for i, (t, text) in enumerate(zip(chapter_titles, chapter_texts)):
            paras = "".join(f"<p>{esc(p)}</p>"
                            for p in text.split("\n") if p.strip())
            z.writestr(f"OEBPS/chap{i}.xhtml",
                       '<html xmlns="http://www.w3.org/1999/xhtml">'
                       f'<head><title>{esc(t)}</title></head><body>'
                       f'<h2>{esc(t)}</h2>{paras}</body></html>',
                       compress_type=zipfile.ZIP_DEFLATED)
    # verify cấu trúc tối thiểu
    with zipfile.ZipFile(out_path) as z:
        names = z.namelist()
        assert names and names[0] == "mimetype", "mimetype không ở đầu zip"
        assert z.getinfo("mimetype").compress_type == zipfile.ZIP_STORED
        chaps = [n for n in names
                 if n.startswith("OEBPS/chap") and n.endswith(".xhtml")]
        assert len(chaps) == len(chapter_texts), "thiếu chương trong epub"
        assert "OEBPS/nav.xhtml" in names and "OEBPS/content.opf" in names
        bad = z.testzip()
        assert bad is None, f"zip hỏng tại {bad}"


def chapter_sort_key(name):
    m = re.match(r"^(\d+)\s*-", name)
    return (int(m.group(1)) if m else 10 ** 9, name)


def process_story(bucket, folder, meta, claimed, default_cover, workdir):
    """Tải 1 truyện, đóng epub vào workdir. Trả (entry, local_epub|None)."""
    prefix = f"{DAXONG}/{folder}"
    files = bucket.list_files(prefix)
    by_name = {e["path"][len(prefix) + 1:]: e for e in files}
    txt_names = sorted([n for n in by_name if n.lower().endswith(".txt")],
                       key=chapter_sort_key)
    if not txt_names:
        return ({"folder": folder, "status": "skipped_zero", "chapters": 0,
                 "built_at": now_iso(),
                 "error": "không có file txt nào"}, None)
    tmpdir = Path(tempfile.mkdtemp(dir=workdir))
    try:
        want = txt_names + [n for n in ("info.json", "cover.png")
                            if n in by_name]
        pairs = [(f"{prefix}/{n}", tmpdir / f"{i}.bin")
                 for i, n in enumerate(want)]
        bucket.download(pairs)
        local = {n: tmpdir / f"{i}.bin" for i, n in enumerate(want)}
        info = {}
        if "info.json" in local:
            try:
                info = json.loads(local["info.json"].read_text(
                    encoding="utf-8", errors="replace"))
            except Exception:
                info = {}
        title = (info.get("title") or folder).strip()
        author = (info.get("author") or "").strip()
        description = info.get("description") or ""
        info_chapters = info.get("chapters") or []
        if len(info_chapters) == len(txt_names):
            titles = [str(c.get("title") if isinstance(c, dict) else c)
                      for c in info_chapters]
        else:
            titles = [re.sub(r"^\d+\s*-\s*", "", n[:-4]) or n[:-4]
                      for n in txt_names]
        texts, src_bytes = [], 0
        for n in txt_names:
            data = local[n].read_bytes()
            src_bytes += len(data)
            texts.append(data.decode("utf-8", errors="replace"))
        cover, cover_kind = None, "none"
        if "cover.png" in local and local["cover.png"].stat().st_size > 0:
            cover = local["cover.png"].read_bytes()
            cover_kind = "own"
        elif default_cover:
            cover, cover_kind = default_cover, "default"
        with _print_lock:
            name = (meta or {}).get("epub_name") or epub_filename(
                title, author, folder, claimed)
            claimed[name] = folder
        out = workdir / (hashlib.sha1(folder.encode()).hexdigest() + ".epub")
        build_epub_file(out, title, author, description, folder,
                        titles, texts, cover)
        entry = {"folder": folder, "title": title, "author": author,
                 "status": "done", "chapters": len(txt_names),
                 "info_chapters": len(info_chapters),
                 "epub_path": f"{EPUB_DIR}/{name}",
                 "epub_size": out.stat().st_size,
                 "src_txt_bytes": src_bytes, "cover": cover_kind,
                 "built_at": now_iso()}
        return entry, out
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


# ---------------------------------------------------------------- plan
def compute_todo(bucket, folders, state, existing_epubs, auto_map, force):
    todo, done, skipped = [], 0, 0
    for folder in folders:
        if force:
            todo.append(folder)
            continue
        entry = state.get(folder)
        if entry and entry.get("status") == "done" \
                and entry.get("epub_path") in existing_epubs:
            auto_dl = (auto_map.get(folder) or {}).get("downloaded")
            if auto_dl and auto_dl != entry.get("chapters"):
                todo.append(folder)  # bù chương / số chương đổi
            else:
                done += 1
        elif entry and entry.get("status") == "skipped_zero":
            auto_dl = (auto_map.get(folder) or {}).get("downloaded")
            if auto_dl:
                todo.append(folder)
            else:
                skipped += 1
        else:
            todo.append(folder)
    return todo, done, skipped


def read_infos(bucket, folders):
    """Batch đọc info.json cho plan full (title/author/total_chapters)."""
    meta = {}
    for start in range(0, len(folders), 500):
        chunk = folders[start:start + 500]
        tmpdir = Path(tempfile.mkdtemp())
        pairs = [(f"{DAXONG}/{f}/info.json", tmpdir / f"{i}.json")
                 for i, f in enumerate(chunk)]
        try:
            bucket.download(pairs)
        except Exception as e:
            log(f"đọc info lô {start} lỗi: {e}")
        for i, folder in enumerate(chunk):
            info = {}
            p = tmpdir / f"{i}.json"
            if p.exists():
                try:
                    info = json.loads(p.read_text(encoding="utf-8",
                                                  errors="replace"))
                except Exception:
                    info = {}
            meta[folder] = {
                "title": (info.get("title") or folder).strip(),
                "author": (info.get("author") or "").strip(),
                "chapters": int(info.get("total_chapters")
                                or len(info.get("chapters") or []) or 0)}
        shutil.rmtree(tmpdir, ignore_errors=True)
        log(f"info {min(start + 500, len(folders))}/{len(folders)}")
    return meta


def cmd_plan(args):
    src, dst = Bucket(SRC_BUCKET), Bucket(EPUB_BUCKET)
    started = time.time()
    folders = sorted(src.list_folders(DAXONG))
    existing = {e["path"] for e in dst.list_files(EPUB_DIR)}
    state = load_merged_state(dst)
    auto_map = load_auto_map(src)
    log(f"DaXong {len(folders)} folder, epub hiện có {len(existing)}, "
        f"state {len(state)} truyện, auto-map {len(auto_map)}")
    if args.folders:
        want = [f.strip() for f in args.folders.split(";") if f.strip()]
        missing = [f for f in want if f not in folders]
        if missing:
            log(f"CẢNH BÁO folder test không có trong DaXong: {missing}")
        todo = [f for f in want if f in folders]
        done = skipped = 0
    else:
        todo, done, skipped = compute_todo(
            bucket, folders, state, existing, auto_map, force=False)
    if args.limit and len(todo) > args.limit:
        todo = todo[:args.limit]
    log(f"todo {len(todo)}, đã xong {done}, bỏ qua 0-txt {skipped}")

    meta = {}
    if args.mode == "full" and todo:
        meta = read_infos(src, todo)
        claimed = {}
        for folder, entry in state.items():
            if entry.get("status") == "done" and entry.get("epub_path"):
                claimed[entry["epub_path"].rsplit("/", 1)[-1]] = folder
        for folder in todo:
            m = meta[folder]
            m["epub_name"] = epub_filename(m["title"], m["author"],
                                           folder, claimed)
            claimed[m["epub_name"]] = folder
        # cân shard theo số chương (greedy binpack)
        shards = [[] for _ in range(args.shards)]
        loads = [0] * args.shards
        for folder in sorted(todo, key=lambda f: -meta[f]["chapters"]):
            k = loads.index(min(loads))
            shards[k].append(folder)
            loads[k] += meta[folder]["chapters"] or 374
        log(f"cân shard chương: min {min(loads)} max {max(loads)}")
    else:
        n = max(1, min(args.shards, len(todo) or 1))
        shards = [todo[i::n] for i in range(n)]

    plan = {"created_at": now_iso(), "mode": args.mode,
            "total_daxong": len(folders), "todo": len(todo),
            "done_before": done, "skipped_zero": skipped,
            "shards": shards, "meta": meta}
    dst.write_json(PLAN_REL, plan, gz=True)
    log(f"đã ghi plan {len(shards)} shard, {time.time() - started:.0f}s")
    out = os.environ.get("GITHUB_OUTPUT")
    if out:
        with open(out, "a", encoding="utf-8") as fh:
            fh.write(f"todo={len(todo)}\n")
            fh.write(f"shard_list={json.dumps(list(range(len(shards))))}\n")
            fh.write(f"total_daxong={len(folders)}\n")
    print(json.dumps({"todo": len(todo), "done": done,
                      "skipped_zero": skipped,
                      "total_daxong": len(folders),
                      "shards": [len(s) for s in shards]}))
    return 0


# ---------------------------------------------------------------- build
def cmd_build(args):
    src, dst = Bucket(SRC_BUCKET), Bucket(EPUB_BUCKET)
    started = time.time()
    deadline = started + args.max_minutes * 60
    plan = dst.read_json_gz(PLAN_REL)
    if not plan or args.shard >= len(plan.get("shards") or []):
        raise SystemExit("không có plan / shard ngoài plan")
    my_folders = plan["shards"][args.shard]
    meta = plan.get("meta") or {}
    state = load_merged_state(dst)
    existing = {e["path"] for e in dst.list_files(EPUB_DIR)}
    claimed = {}
    for folder, entry in state.items():
        if entry.get("status") == "done" and entry.get("epub_path"):
            claimed[entry["epub_path"].rsplit("/", 1)[-1]] = folder
    default_cover = src.read_bytes(DEFAULT_COVER_REL)
    log(f"shard {args.shard}: {len(my_folders)} truyện, "
        f"bìa mặc định {'có' if default_cover else 'KHÔNG tải được'}")

    # bỏ truyện đã xong sau khi plan (resume cùng plan)
    todo = []
    for folder in my_folders:
        entry = state.get(folder)
        if plan.get("mode") != "test" and entry \
                and entry.get("status") == "done" \
                and entry.get("epub_path") in existing:
            continue
        todo.append(folder)
    log(f"cần đóng {len(todo)} (đã xong sẵn {len(my_folders) - len(todo)})")

    workdir = Path(tempfile.mkdtemp(prefix="epub-shard-"))
    progress = {"shard": args.shard, "updated_at": now_iso(), "stories": {}}
    progress_rel = (f"{STATE_DIR}/progress-{plan.get('mode') or 'diff'}"
                    f"-shard{args.shard}.json")
    stats = {"done": 0, "skipped_zero": 0, "error": 0, "deferred": 0,
             "chapters": 0, "epub_bytes": 0}
    errors = []
    pending_uploads = []  # (local, remote, entry)

    def flush_uploads():
        if not pending_uploads:
            return
        adds = [(str(local), remote)
                for local, remote, _ in pending_uploads]
        dst.upload(adds)
        for local, remote, entry in pending_uploads:
            progress["stories"][entry["folder"]] = entry
            stats["done"] += 1
            stats["chapters"] += entry["chapters"]
            stats["epub_bytes"] += entry["epub_size"]
            local.unlink(missing_ok=True)
        pending_uploads.clear()
        progress["updated_at"] = now_iso()
        dst.write_json(progress_rel, progress)
        elapsed = max(time.time() - started, 1)
        log(f"shard {args.shard}: xong {stats['done']}/{len(todo)} truyện, "
            f"{stats['chapters']} chương, "
            f"{stats['epub_bytes'] / 1e6:.0f} MB, "
            f"{stats['done'] / elapsed * 60:.1f} truyện/phút, "
            f"{stats['chapters'] / elapsed * 60:.0f} chương/phút")

    def work(folder):
        if time.time() > deadline - 120:
            return folder, None, None, "deferred"
        try:
            entry, local = process_story(
                src, folder, meta.get(folder), claimed,
                default_cover, workdir)
            return folder, entry, local, None
        except Exception as e:
            return folder, None, None, f"{type(e).__name__}: {e}"[:300]

    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        futures = [ex.submit(work, f) for f in todo]
        for fut in as_completed(futures):
            folder, entry, local, err = fut.result()
            if err == "deferred":
                stats["deferred"] += 1
            elif err:
                stats["error"] += 1
                errors.append({"folder": folder, "error": err})
                progress["stories"][folder] = {
                    "folder": folder, "status": "error", "error": err,
                    "built_at": now_iso()}
                log(f"LỖI {folder}: {err}")
            elif entry["status"] == "skipped_zero":
                stats["skipped_zero"] += 1
                progress["stories"][folder] = entry
                log(f"BỎ QUA 0 txt: {folder}")
            else:
                pending_uploads.append((local, entry["epub_path"], entry))
                if len(pending_uploads) >= 16:
                    flush_uploads()
    flush_uploads()
    progress["updated_at"] = now_iso()
    dst.write_json(progress_rel, progress)
    elapsed = time.time() - started
    report = {"shard": args.shard, "mode": plan.get("mode"),
              "finished_at": now_iso(), "elapsed_s": round(elapsed),
              "assigned": len(my_folders), "todo": len(todo), **stats,
              "errors": errors[:100],
              "stories_per_min": round(stats["done"] / max(elapsed, 1) * 60, 2),
              "chapters_per_min": round(
                  stats["chapters"] / max(elapsed, 1) * 60, 1)}
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    dst.write_json(f"{STATE_DIR}/report-shard{args.shard}-{ts}.json",
                      report)
    log(f"shard {args.shard} KẾT THÚC: {json.dumps(report, ensure_ascii=False)}")
    shutil.rmtree(workdir, ignore_errors=True)
    return 0 if stats["error"] == 0 else 1


# ---------------------------------------------------------------- catalog
def cmd_catalog(args):
    src, dst = Bucket(SRC_BUCKET), Bucket(EPUB_BUCKET)
    folders = sorted(src.list_folders(DAXONG))
    folder_set = set(folders)
    epub_files = {e["path"]: e for e in dst.list_files(EPUB_DIR)}
    state = load_merged_state(dst)
    auto_map = load_auto_map(src)
    catalog, skipped, errors, missing = [], [], [], []
    for folder in folders:
        entry = state.get(folder)
        if entry and entry.get("status") == "done" \
                and entry.get("epub_path") in epub_files:
            catalog.append({
                "title": entry.get("title") or folder,
                "author": entry.get("author") or "",
                "folder": folder,
                "chapters": entry.get("chapters"),
                "size": epub_files[entry["epub_path"]].get("size")
                        or entry.get("epub_size"),
                "path": entry["epub_path"],
                "cover": entry.get("cover")})
        elif entry and entry.get("status") == "skipped_zero":
            skipped.append(folder)
        elif entry and entry.get("status") == "error":
            errors.append({"folder": folder, "error": entry.get("error")})
        else:
            missing.append(folder)
    catalog.sort(key=lambda x: x["title"].lower())
    total_bytes = sum(c["size"] or 0 for c in catalog)
    payload = {"generated_at": now_iso(), "count": len(catalog),
               "total_bytes": total_bytes, "stories": catalog}
    dst.write_json(CATALOG_REL, payload)
    # state gọn: chỉ truyện còn trong DaXong
    dst.write_json(STATE_REL, {
        "version": 1, "updated_at": now_iso(),
        "stories": {f: state[f] for f in folders if f in state}}, gz=True)
    extra_epubs = sorted(set(epub_files)
                         - {c["path"] for c in catalog})
    report = {"generated_at": now_iso(), "daxong_folders": len(folders),
              "epub_files": len(epub_files), "catalog_count": len(catalog),
              "total_epub_bytes": total_bytes,
              "avg_epub_bytes": round(total_bytes / len(catalog))
              if catalog else 0,
              "skipped_zero": skipped, "errors": errors,
              "missing_count": len(missing), "missing_sample": missing[:50],
              "extra_epubs_count": len(extra_epubs),
              "extra_epubs_sample": extra_epubs[:50],
              "bucket": dst.bucket_info()}
    dst.write_json(f"{STATE_DIR}/last-catalog-report.json", report)
    log(json.dumps({k: v for k, v in report.items()
                    if k not in ("skipped_zero", "errors",
                                 "missing_sample", "extra_epubs_sample")},
                   ensure_ascii=False))
    log(f"skipped_zero {len(skipped)}, errors {len(errors)}, "
        f"missing {len(missing)}, extra {len(extra_epubs)}")
    return 0


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("plan")
    p.add_argument("--mode", choices=["test", "full", "diff"],
                   default="diff")
    p.add_argument("--shards", type=int, default=4)
    p.add_argument("--limit", type=int, default=0)
    p.add_argument("--folders", default="")
    b = sub.add_parser("build")
    b.add_argument("--shard", type=int, required=True)
    b.add_argument("--max-minutes", type=int, default=330)
    b.add_argument("--workers", type=int, default=4)
    sub.add_parser("catalog")
    args = ap.parse_args()
    if args.cmd == "plan":
        return cmd_plan(args)
    if args.cmd == "build":
        return cmd_build(args)
    return cmd_catalog(args)


if __name__ == "__main__":
    sys.exit(main())
