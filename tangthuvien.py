#!/usr/bin/env python3
"""Core tải Tàng Thư Viện bằng EXTENSION VBOOK (Young chốt 2026-12-16).

Extension: "Tàng Thư Viện (ORG)" của Alex, version 1, source
https://tangthuvien.org, plugin.zip trong registry vBook
(https://www.vbookext.me/api/plugin.json). Script mã hoá được giải bằng
libvbcrypto qua vbook_engine.py (QuickJS host bridge, port từ
hf-space-bulkext). Bản ivanzzz v2 dùng Engine.newBrowser (WebView
Android) nên không chạy trên Linux Actions/Space; bản Alex chạy fetch
thuần và đã test thật catalog/detail/toc/chap.

Mọi dữ liệu truyện đi qua extension:
  Catalog  search.js với input "/api/book?status=COMPLETED", phân trang
           bằng data2 (trang kế) — toàn bộ truyện đã hoàn thành.
  Detail   detail.js, Toc toc.js, Chap chap.js.
Không gọi API chương trực tiếp của web nữa. Cover tải bằng requests từ
URL extension trả về. HTTP 429/403 (host bridge chặn) -> StopRun, lưu
progress, resume sau. Nhịp chậm: mọi request qua host đều giãn cách.

Đích bucket uri410/NovelBook_TruyenCloud:
  KhoTruyen/DaXong/<folder tên truyện>/info.json + cover.png
                                        + NNNN - <tên chương>.txt
Chương khoá/VIP: extension trả lỗi khoá -> bỏ qua, ghi skipped.
"""
import html as htmlmod
import io
import os
import queue
import threading
import json
import random
import re
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

import vbook_engine
from vbook_engine import ExtensionError, VBookExtension

SITE = "https://tangthuvien.org"
BUCKET = "uri410/NovelBook_TruyenCloud"
EXT_DIR = Path(__file__).resolve().parent / "ext"
# Mode: daxong (348 truyện COMPLETED -> KhoTruyen/DaXong) hoặc
# dangra (6.584 truyện UPDATING -> KhoTruyen/DangRa, Young chốt 2026-12-16).
MODES = {
    "daxong": {"prefix": "KhoTruyen/DaXong",
               "catalog_dir": "_catalog_tangthuvien",
               "input": "/api/book?status=COMPLETED",
               "status_label": "Hoàn Thành", "min_catalog": 300},
    "dangra": {"prefix": "KhoTruyen/DangRa",
               "catalog_dir": "_catalog_tangthuvien_dangra",
               "input": "/api/book?status=UPDATING",
               "status_label": "Đang Ra", "min_catalog": 6000},
}
MODE = "daxong"
PREFIX = CATALOG_DIR = COMPLETED_INPUT = STATUS_LABEL = None
MIN_CATALOG = 300


def set_mode(mode):
    global MODE, PREFIX, CATALOG_DIR, COMPLETED_INPUT, STATUS_LABEL, MIN_CATALOG
    MODE = (mode or "daxong").strip().lower()
    if MODE not in MODES:
        raise ValueError(f"TTV_MODE không hợp lệ: {mode}")
    cfg = MODES[MODE]
    PREFIX, CATALOG_DIR = cfg["prefix"], cfg["catalog_dir"]
    COMPLETED_INPUT, STATUS_LABEL = cfg["input"], cfg["status_label"]
    MIN_CATALOG = cfg["min_catalog"]
    return MODE


set_mode(os.environ.get("TTV_MODE", "daxong"))
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")
CHAPTER_DELAY = 1.2  # 4 luồng/process, giảm đồng thời tránh timeout
PAGE_DELAY = 1.5
TOTAL_LANES = 40          # 20 job GitHub Actions + 20 Space HF
SPACE_LANE = 20           # Space 1 nhận lát 20/40; Space k nhận 19+k; Actions 0..19/40
FLUSH_EVERY_FILES = 25    # upload chương theo đợt nhỏ, thấy tốc độ thật
FLUSH_EVERY_SECONDS = 45


class StopRun(Exception):
    """429/403 hoặc dừng tay: lưu state, resume sau."""


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


# ---------------------------------------------------------------------------
# Host bridge pacing + 429/403 stop: bọc Host.http_fetch của engine.
# ---------------------------------------------------------------------------
_tls = threading.local()          # pacing riêng từng luồng truyện
_circuit = {"until": 0.0, "strikes": 0, "hits": 0}
_circuit_lock = threading.Lock()
_orig_http_fetch = vbook_engine.Host.http_fetch


def _trip_circuit(status):
    with _circuit_lock:
        _circuit["strikes"] += 1
        _circuit["hits"] += 1
        backoff = min(300, 30 * (2 ** min(_circuit["strikes"] - 1, 4)))
        _circuit["until"] = time.time() + backoff + random.uniform(0, 10)
        log(f"CIRCUIT BREAKER HTTP {status}: pause nguồn {backoff}s "
            f"(lần {_circuit['hits']})")
        return backoff


def _wait_circuit():
    while True:
        with _circuit_lock:
            wait = _circuit["until"] - time.time()
        if wait <= 0:
            return
        time.sleep(min(wait, 5))


def _paced_http_fetch(self, url, options_json):
    _wait_circuit()
    gap = getattr(_tls, "gap", PAGE_DELAY)
    last = getattr(_tls, "last", 0.0)
    wait = last + gap + random.uniform(0, 0.8) - time.time()
    if wait > 0:
        time.sleep(wait)
    _tls.last = time.time()
    hid = _orig_http_fetch(self, url, options_json)
    status = self.http_entries[hid]["status"]
    if status in (429, 403):
        _trip_circuit(status)
        raise StopRun(f"HTTP {status} at {url}")
    if status and status < 400:
        with _circuit_lock:
            _circuit["strikes"] = max(0, _circuit["strikes"] - 1)
    return hid


vbook_engine.Host.http_fetch = _paced_http_fetch


class Client:
    """Extension vBook Tàng Thư Viện (Alex) chạy qua vbook_engine."""

    def __init__(self, ext_dir=None):
        self.ext = VBookExtension(str(ext_dir or EXT_DIR))
        meta = self.ext.metadata
        log(f"Extension vBook: {meta.get('name')} v{meta.get('version')} "
            f"bởi {meta.get('author')} ({meta.get('source')})")
        self.s = requests.Session()
        self.s.headers.update({"User-Agent": UA})
        self._last_cover = 0.0

    def _run(self, role, *args, gap=PAGE_DELAY):
        _tls.gap = gap
        return self.ext.run(role, *args)

    def catalog_page(self, page):
        out = self._run("search", COMPLETED_INPUT, str(page)) or {}
        return out.get("data") or [], out.get("data2")

    def detail(self, link):
        _tls.gap = PAGE_DELAY
        return self.ext.detail(link) or {}

    def toc(self, link):
        _tls.gap = PAGE_DELAY
        return self.ext.toc(link) or []

    def chap(self, url):
        _tls.gap = CHAPTER_DELAY
        return self.ext.chap(url)

    def get_bytes(self, url):
        wait = self._last_cover + 1.0 - time.time()
        if wait > 0:
            time.sleep(wait)
        self._last_cover = time.time()
        r = self.s.get(url, timeout=40)
        if r.status_code in (429, 403):
            _trip_circuit(r.status_code)
            raise StopRun(f"HTTP {r.status_code} at {url}")
        return r


def clean_title(name):
    return re.sub(r"^\[[^\]]+\]\s*", "", (name or "").strip()).strip()


def safe_name(title, max_bytes=180):
    s = re.sub(r'[\\/:*?"<>|\x00-\x1f]', " ", str(title or "Truyen")).strip()
    s = re.sub(r"\s+", " ", s).strip(" .") or "Truyen"
    while len(s.encode("utf-8")) > max_bytes:
        s = s[:-1].rstrip(" .")
    return s


def chapter_filename(idx, label):
    base = safe_name(label, max_bytes=190)
    name = f"{idx:04d} - {base}.txt"
    while len(name.encode("utf-8")) > 220:
        base = base[:-1].rstrip(" .")
        name = f"{idx:04d} - {base}.txt"
    return name


def fetch_catalog(client):
    """Toàn bộ truyện đã hoàn thành qua extension search.js."""
    out, page, seen = [], 1, set()
    while True:
        items, nxt = client.catalog_page(page)
        added = 0
        for it in items:
            link = (it.get("link") or "").strip()
            if not link or link in seen:
                continue
            seen.add(link)
            m = re.search(r"/book/([a-f0-9]+)", link)
            out.append({
                "id": m.group(1) if m else link,
                "slug": m.group(1) if m else link,
                "link": link,
                "title": clean_title(it.get("name")),
                "raw_title": it.get("name"),
                "cover": it.get("cover") or "",
                "last_chapter": None,
                "translate_type": None,
            })
            added += 1
        log(f"catalog (extension) page {page}: +{added} (tổng {len(out)})")
        if not items or not nxt:
            break
        try:
            page = int(nxt)
        except (TypeError, ValueError):
            break
        if page > 1000:
            break
    assign_unique_folders(out)
    return out


def assign_unique_folders(books):
    """Truyện trùng tên -> folder thêm hậu tố id ngắn, tránh trộn chương."""
    from collections import Counter
    counts = Counter(safe_name(b["title"]).lower() for b in books)
    for b in books:
        base = safe_name(b["title"])
        if counts[base.lower()] > 1:
            b["folder"] = safe_name(f"{base} ({str(b['id'])[:6]})")
    return books


def fetch_catalog_cached(client, storage):
    """Ưu tiên catalog stories.json trong bucket (tránh 40 luồng x 35 trang
    dội vào web); chưa có/thiếu thì quét qua extension rồi ghi lại."""
    try:
        cached = storage.read_json(f"{CATALOG_DIR}/stories.json")
    except Exception:
        cached = None
    if cached and len(cached) >= MIN_CATALOG:
        log(f"catalog từ bucket stories.json: {len(cached)} truyện")
        return cached
    books = fetch_catalog(client)
    try:
        storage.write_json(f"{CATALOG_DIR}/stories.json", books)
    except Exception as e:
        log(f"ghi catalog cache lỗi (bỏ qua): {e}")
    return books


def lane_books(books, lane, lanes=TOTAL_LANES):
    """1 luồng 1 truyện: lát lane/lanes, các lát rời nhau, phủ toàn catalog."""
    if not 0 <= lane < lanes:
        raise ValueError(f"lane {lane} ngoài 0..{lanes - 1}")
    return [b for i, b in enumerate(books) if i % lanes == lane]


def clean_text(text):
    text = str(text or "")
    if "<" in text and ">" in text:
        text = re.sub(r"(?i)<br\s*/?>", "\n", text)
        text = re.sub(r"(?i)</p\s*>", "\n\n", text)
        text = re.sub(r"(?i)</h[1-6]\s*>", "\n\n", text)
        text = re.sub(r"<[^>]+>", "", text)
        text = htmlmod.unescape(text)
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def to_png(raw):
    try:
        from PIL import Image
        img = Image.open(io.BytesIO(raw)).convert("RGB")
        buf = io.BytesIO()
        img.save(buf, "PNG")
        return buf.getvalue()
    except Exception as e:
        log(f"  cover convert failed: {e}")
        return None


def fetch_cover_png(client, cover_url):
    if not cover_url:
        return None
    cands = [cover_url,
             cover_url.replace("cdn.apptruyen.net", "cdn.truyenonl.net"),
             cover_url.replace("cdn.truyenonl.net", "cdn.apptruyen.net")]
    seen = set()
    for url in cands:
        if url in seen:
            continue
        seen.add(url)
        try:
            r = client.get_bytes(url)
        except StopRun:
            raise
        except Exception as e:
            log(f"  cover try failed {url}: {e}")
            continue
        if r.status_code == 200 and len(r.content) > 2000:
            png = to_png(r.content)
            if png:
                return png
    return None


# ---------------------------------------------------------------------------
# Storage: local dir / bucket mount (/data) / HF bucket API.
# ---------------------------------------------------------------------------
class LocalStorage:
    """Ghi vào thư mục local có cấu trúc như bucket (test / Space mount)."""

    def __init__(self, root):
        self.root = Path(root)
        self._lock = threading.RLock()

    def _dir(self, folder):
        return self.root / PREFIX / folder

    def existing_files(self, folder):
        d = self._dir(folder)
        return {p.name for p in d.iterdir() if p.is_file()} if d.exists() else set()

    def write_story_file(self, folder, name, data):
        d = self._dir(folder)
        d.mkdir(parents=True, exist_ok=True)
        p = d / name
        tmp = d / f".{name}.{threading.get_ident()}.tmp"
        if isinstance(data, str):
            tmp.write_text(data, encoding="utf-8")
        else:
            tmp.write_bytes(data)
        tmp.replace(p)

    def read_json(self, rel):
        p = self.root / rel
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            return None

    def write_json(self, rel, obj):
        p = self.root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_name(f".{p.name}.{threading.get_ident()}.tmp")
        tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1),
                       encoding="utf-8")
        tmp.replace(p)

    def flush(self):
        pass


class BucketStorage:
    """Ghi qua HF bucket API (GitHub Actions). Stage local, flush theo lô."""

    def __init__(self, token, staging):
        from huggingface_hub import HfApi
        self.token = token
        self.api = HfApi(token=token)
        self.staging = Path(staging)
        self.staging.mkdir(parents=True, exist_ok=True)
        self._pending = []
        self._existing_cache = {}
        self._last_flush = time.time()
        self._lock = threading.RLock()

    def existing_files(self, folder):
        if folder not in self._existing_cache:
            from huggingface_hub import list_bucket_tree
            names = set()
            try:
                for e in list_bucket_tree(
                        BUCKET, prefix=f"{PREFIX}/{folder}/",
                        recursive=False, token=self.token):
                    p = getattr(e, "path", "")
                    if p:
                        names.add(p.split("/")[-1])
            except Exception as e:
                log(f"  list existing failed {folder}: {e}")
            self._existing_cache[folder] = names
        return set(self._existing_cache[folder])

    def _stage(self, remote, data):
        local = self.staging / remote
        local.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(data, str):
            local.write_text(data, encoding="utf-8")
        else:
            local.write_bytes(data)
        self._pending.append((str(local), remote))

    def write_story_file(self, folder, name, data):
        with self._lock:
            self._stage(f"{PREFIX}/{folder}/{name}", data)
            self._existing_cache.setdefault(folder, set()).add(name)
            if (len(self._pending) >= FLUSH_EVERY_FILES
                    or time.time() - self._last_flush >= FLUSH_EVERY_SECONDS):
                self.flush()

    def read_json(self, rel):
        import tempfile
        tmp = Path(tempfile.mkdtemp()) / "x.json"
        try:
            self.api.download_bucket_files(BUCKET, [(rel, str(tmp))])
            return json.loads(tmp.read_text(encoding="utf-8"))
        except Exception:
            return None

    def write_json(self, rel, obj):
        with self._lock:
            self._stage(rel, json.dumps(obj, ensure_ascii=False, indent=1))
            self.flush()

    def flush(self):
        with self._lock:
            if not self._pending:
                return
            from huggingface_hub import batch_bucket_files
            adds, self._pending = self._pending, []
            for attempt in range(3):
                try:
                    batch_bucket_files(BUCKET, add=adds, token=self.token)
                    break
                except Exception as e:
                    log(f"  flush lỗi lần {attempt + 1}: {e}")
                    if attempt == 2:
                        self._pending = adds + self._pending
                        raise
                    time.sleep(5 * (attempt + 1) + random.uniform(0, 3))
            self._last_flush = time.time()
            log(f"  flushed {len(adds)} files -> bucket")


LOCK_WORDS = ("khoá", "khóa", "vip", "lock", "trả phí", "mua chương")


def download_story(client, storage, book, stop_flag=None):
    """Tải 1 truyện qua extension. Chương đã có trong folder thì bỏ qua."""
    title = book["title"]
    folder = safe_name(title)
    link = book["link"]
    log(f"== {title} ({link})")
    detail = {}
    for attempt in range(3):
        try:
            detail = client.detail(link)
            if detail:
                break
        except StopRun:
            _wait_circuit()
            if attempt == 2:
                raise
        except Exception as e:
            log(f"  detail lỗi lần {attempt + 1}: {e}")
            time.sleep(3 * (attempt + 1))
    if not detail:
        raise RuntimeError("extension detail trống sau 3 lần thử")
    title = clean_title(detail.get("name")) or title
    # Catalog DangRa gán sẵn folder duy nhất cho truyện trùng tên.
    folder = book.get("folder") or safe_name(title)
    toc = []
    for attempt in range(3):
        try:
            toc = client.toc(link)
            if toc:
                break
        except StopRun:
            _wait_circuit()
            if attempt == 2:
                raise
        except Exception as e:
            log(f"  toc lỗi lần {attempt + 1}: {e}")
            time.sleep(3 * (attempt + 1))
    toc = [c for c in toc if (c.get("url") or c.get("link"))]
    if not toc:
        raise RuntimeError("extension toc trống sau 3 lần thử")
    existing = storage.existing_files(folder)
    existing_idx = set()
    for name in existing:
        m = re.match(r"(\d{4}) - .*\.txt$", name)
        if m:
            existing_idx.add(int(m.group(1)))
    log(f"  toc (extension) {len(toc)} chương, đã có sẵn "
        f"{len(existing_idx)} file chương")

    # 1 luồng 1 truyện + thấy ngay trên bucket: ghi info.json + cover.png
    # ngay khi bắt đầu truyện (info cuối truyện ghi đè bản chuẩn), flush luôn.
    toc_labels = [(c.get("name") or f"Chương {i}").strip()
                  for i, c in enumerate(toc, 1)]
    cover_missing = "cover.png" not in existing
    if cover_missing:
        png = fetch_cover_png(client, detail.get("cover") or book.get("cover"))
        if png:
            storage.write_story_file(folder, "cover.png", png)
            cover_missing = False
        else:
            log("  cover MISSING (ghi defect), vẫn ghi info+chương")
    storage.write_story_file(folder, "info.json", json.dumps({
        "title": title,
        "author": (detail.get("author") or "").strip(),
        "description": clean_text(detail.get("description") or ""),
        "status": STATUS_LABEL,
        "cover": "cover.png",
        "total_chapters": len(toc_labels),
        "chapters": toc_labels,
    }, ensure_ascii=False, indent=2))
    storage.flush()

    labels, skipped, failed, new = [], [], [], 0
    for idx, ch in enumerate(toc, 1):
        if stop_flag is not None and stop_flag():
            storage.flush()
            raise StopRun("stopped by user")
        label = (ch.get("name") or f"Chương {idx}").strip()
        if idx in existing_idx:
            labels.append(label)
            continue
        raw, chap_err = None, None
        for attempt in range(4):
            try:
                raw = client.chap(ch.get("url") or ch.get("link"))
                chap_err = None
                break
            except StopRun as e:
                chap_err = e
                _wait_circuit()   # circuit-breaker: pause rồi thử lại
                continue
            except ExtensionError as e:
                chap_err = e
                if any(w in str(e).lower() for w in LOCK_WORDS):
                    break
                if "trống" in str(e).lower() or "không tải được chương" in str(e).lower():
                    break  # chương trống thật: 2 lần thử là đủ, tránh ì ạch
                log(f"  ch {idx} lỗi tạm lần {attempt + 1}: {e}")
                time.sleep(5 * (attempt + 1) + random.uniform(0, 3))
        if chap_err is not None:
            if isinstance(chap_err, StopRun):
                raise chap_err
            msg = str(chap_err).lower()
            if "trống" in msg or "không tải được chương" in msg:
                skipped.append(idx)
                log(f"  ch {idx} nội dung trống phía web, bỏ qua ghi skipped")
                continue
            if any(w in msg for w in LOCK_WORDS):
                skipped.append(idx)
                log(f"  ch {idx} khoá/VIP, bỏ qua: {chap_err}")
                continue
            failed.append({"number": idx, "error": str(chap_err)[:200]})
            log(f"  ch {idx} extension FAILED sau retry: {chap_err}")
            continue
        text = clean_text(raw)
        # Bỏ dòng tiêu đề chương lặp ở đầu (extension chap chèn <h2>).
        lines = text.split("\n")
        if lines and label and lines[0].strip() == label:
            text = "\n".join(lines[1:]).strip()
        if len(text) < 30:
            if True:  # nội dung <30 ký tự sau nhiều lượt retry = placeholder/trống phía web
                skipped.append(idx)
                log(f"  ch {idx} placeholder/chương ảnh phía web, bỏ qua ghi skipped")
                continue
            if any(w in text.lower() for w in LOCK_WORDS):
                skipped.append(idx)
                log(f"  ch {idx} khoá/VIP (nội dung ngắn), bỏ qua")
                continue
            failed.append({"number": idx,
                           "error": f"content too short ({len(text)} chars)"})
            continue
        labels.append(label)
        storage.write_story_file(folder, chapter_filename(idx, label), text)
        new += 1
        if new % 10 == 0:
            log(f"  ...+{new} chương mới")

    if failed:
        storage.flush()
        return {"title": title, "slug": book["slug"], "folder": folder,
                "status": "failed", "chapters": len(labels),
                "toc_total": len(toc), "skipped": skipped,
                "error": f"{len(failed)} chương lỗi: {failed[:3]}",
                "updated_at": datetime.now(timezone.utc).isoformat()}
    if not labels:
        return {"title": title, "slug": book["slug"], "folder": folder,
                "status": "failed", "chapters": 0, "toc_total": len(toc),
                "skipped": skipped,
                "error": "không có chương free (khoá hết hoặc toc trống)",
                "updated_at": datetime.now(timezone.utc).isoformat()}

    info = {
        "title": title,
        "author": (detail.get("author") or "").strip(),
        "description": clean_text(detail.get("description") or ""),
        "status": STATUS_LABEL,
        "cover": "cover.png",
        "total_chapters": len(labels),
        "chapters": labels,
    }
    storage.write_story_file(folder, "info.json",
                             json.dumps(info, ensure_ascii=False, indent=2))
    storage.flush()
    status = "partial" if skipped else "done"
    log(f"  {status.upper()}: {len(labels)}/{len(toc)} chương "
        f"(+{new} mới), skipped {len(skipped)}, cover_missing={cover_missing}")
    return {"title": title, "slug": book["slug"], "folder": folder,
            "status": status, "chapters": len(labels), "new_chapters": new,
            "toc_total": len(toc), "skipped": skipped,
            "cover_missing": cover_missing, "error": None,
            "updated_at": datetime.now(timezone.utc).isoformat()}


def run_books(client, storage, books, progress, progress_rel,
              max_stories=0, deadline=None, stop_flag=None, threads=1):
    """Chạy lát truyện: mỗi luồng 1 truyện riêng tại một thời điểm.

    threads>1: mỗi worker có Client/extension riêng, lấy truyện từ hàng
    đợi của lát (không trùng), progress ghi atomic dưới lock.
    """
    stories = progress.setdefault("stories", {})
    todo = [b for b in books
            if (stories.get(b["slug"]) or {}).get("status")
            not in ("done", "partial")]
    if max_stories:
        todo = todo[:max_stories]
    threads = max(1, min(int(threads or 1), len(todo) or 1))
    log(f"run_books: {len(todo)} truyện, {threads} luồng truyện song song")
    q = queue.Queue()
    for b in todo:
        q.put(b)
    state = {"ran": 0, "stopped": False}
    lock = threading.Lock()

    def save_progress():
        progress["updated_at"] = datetime.now(timezone.utc).isoformat()
        try:
            storage.write_json(progress_rel, progress)
        except Exception as e:
            log(f"ghi progress lỗi (resume bằng file đã có): {e}")

    def worker(wid):
        wclient = client if (threads == 1 and wid == 0) else Client()
        while True:
            if state["stopped"] or (stop_flag and stop_flag()):
                return
            if deadline and time.time() > deadline:
                log("Hết ngân sách thời gian.")
                return
            try:
                book = q.get_nowait()
            except queue.Empty:
                return
            try:
                rec = download_story(wclient, storage, book,
                                     stop_flag=stop_flag)
            except StopRun as e:
                rec = {"title": book["title"], "slug": book["slug"],
                       "status": "failed",
                       "error": f"STOPPED: {e} (resume sau)",
                       "updated_at": datetime.now(timezone.utc).isoformat()}
                log(f"STOP luồng {wid}: {e}")
                with lock:
                    state["stopped"] = True
            except Exception as e:
                rec = {"title": book["title"], "slug": book["slug"],
                       "status": "failed", "error": str(e)[:300],
                       "updated_at": datetime.now(timezone.utc).isoformat()}
                log(f"FAILED {book['title']}: {e}")
            with lock:
                stories[book["slug"]] = rec
                state["ran"] += 1
                save_progress()
            q.task_done()

    for pass_no in range(3):
        if pass_no:
            retry = [b for b in todo
                     if (stories.get(b["slug"]) or {}).get("status")
                     not in ("done", "partial")]
            if not retry or state["stopped"] or (stop_flag and stop_flag()):
                break
            if deadline and time.time() > deadline:
                break
            log(f"Retry pass {pass_no + 1}: {len(retry)} truyện failed, "
                f"nghỉ {20 * pass_no}s tránh lỗi mạng")
            time.sleep(20 * pass_no)
            for b in retry:
                q.put(b)
        if threads == 1:
            worker(0)
        else:
            pool = [threading.Thread(target=worker, args=(i,), daemon=True)
                    for i in range(threads)]
            for t in pool:
                t.start()
            for t in pool:
                t.join()
        if state["stopped"]:
            break
    try:
        storage.flush()
    except Exception as e:
        log(f"flush cuối lỗi: {e}")
    return state["ran"], state["stopped"]

def progress_summary(progress, catalog_len=None):
    stories = (progress or {}).get("stories") or {}
    counts = {}
    for r in stories.values():
        counts[r.get("status")] = counts.get(r.get("status"), 0) + 1
    chapters = sum(r.get("chapters") or 0 for r in stories.values())
    return {"catalog": catalog_len, "counts": counts,
            "chapters": chapters, "tracked": len(stories)}
