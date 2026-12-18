#!/usr/bin/env python3
"""Core tải 3 kho MTC + AppTruyenPro + TruyệnCV.io (Young chốt 2026-12-18).

Plan/dedupe đã xong: 29.189 truyện (plan.json.gz đóng gói kèm, seed lên
bucket _catalog_3kho/stories.json). Phân lát 40 rời nhau cân bằng theo
chapters_est (greedy bin-packing): GitHub Actions lát 0..19, HF Space
20..39. Mỗi process 6 luồng truyện (MTC 6 luồng/IP ~6,94 chap/s; ATP
giới hạn 2 đồng thời, TCV 1 đồng thời/IP theo adapter notes).

Đích bucket uri410/NovelBook_TruyenCloud:
  KhoTruyen/DaXong/<tên truyện>/  (Hoàn Thành)
  KhoTruyen/DangRa/<tên truyện>/  (Đang Ra, gồm tạm dừng MTC)
info.json đúng schema (title,author,description,status,cover,
total_chapters,chapters[]), cover.png, NNNN - <tên chương>.txt thuần,
filename truncate theo byte. Folder đã có mà progress của lát không có
record -> skip (không ghi đè kho cũ); folder của chính lát (progress
in_progress) -> resume, bỏ qua chương đã có. Chương khoá/VIP/coin skip
ghi skipped_locked, chương trống/placeholder ghi skipped_empty, không
bypass. 429/403 -> circuit-breaker pause nguồn rồi retry.
"""
import gzip
import hashlib
import html as htmlmod
import io
import json
import os
import queue
import random
import re
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import requests

BUCKET = "uri410/NovelBook_TruyenCloud"
CATALOG_DIR = "_catalog_3kho"
TOTAL_LANES = 40
FLUSH_EVERY_FILES = 100
FLUSH_EVERY_SECONDS = 60
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")
LOCK_WORDS = ("khoá", "khóa", "vip", "lock", "trả phí", "mua chương",
              "coin", "đăng nhập để đọc")


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


class CircuitError(Exception):
    """429/403 từ nguồn: circuit-breaker đã trip, chờ rồi retry."""


class LockedChapter(Exception):
    pass


class DeadlineExceeded(Exception):
    pass


# ---------------------------------------------------------------------------
# Circuit breaker theo nguồn + semaphore đồng thời theo nguồn.
# ---------------------------------------------------------------------------
_circuits = {}
_circuits_lock = threading.Lock()
_semaphores = {"mtc": threading.Semaphore(8),
               "apptruyenpro": threading.Semaphore(2),
               "truyencv": threading.Semaphore(1)}


def _circuit(source):
    with _circuits_lock:
        return _circuits.setdefault(
            source, {"until": 0.0, "strikes": 0, "hits": 0})


def trip_circuit(source, status):
    c = _circuit(source)
    with _circuits_lock:
        c["strikes"] += 1
        c["hits"] += 1
        backoff = min(300, 30 * (2 ** min(c["strikes"] - 1, 4)))
        c["until"] = time.time() + backoff + random.uniform(0, 10)
    log(f"CIRCUIT BREAKER {source} HTTP {status}: pause nguồn {backoff}s "
        f"(lần {c['hits']})")


def wait_circuit(source, deadline=None):
    while True:
        wait = _circuit(source)["until"] - time.time()
        if wait <= 0:
            return
        if deadline and time.time() + wait > deadline:
            raise DeadlineExceeded("circuit pause vượt deadline")
        time.sleep(min(wait, 5))


def circuit_hits():
    with _circuits_lock:
        return {k: v["hits"] for k, v in _circuits.items() if v["hits"]}


# ---------------------------------------------------------------------------
# Helpers text / filename
# ---------------------------------------------------------------------------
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


def clean_text(text):
    text = str(text or "")
    if "<" in text and ">" in text:
        text = re.sub(r"(?i)<br\s*/?>", "\n", text)
        text = re.sub(r"(?i)</p\s*>", "\n\n", text)
        text = re.sub(r"(?i)</h[1-6]\s*>", "\n\n", text)
        text = re.sub(r"<[^>]+>", "\n", text)
        text = htmlmod.unescape(text)
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    lines = [ln.strip() for ln in text.split("\n")]
    text = "\n".join(lines)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def strip_tags(s):
    return htmlmod.unescape(re.sub(r"<[^>]+>", "", s or "")).strip()


def story_key(book):
    return f"{book['source']}:{book.get('id') or book.get('slug')}"


def story_prefix(book):
    return ("KhoTruyen/DaXong" if book.get("status") == "Hoàn Thành"
            else "KhoTruyen/DangRa")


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


# ---------------------------------------------------------------------------
# HTTP client + adapters 3 nguồn. Mỗi worker thread 1 Client (session riêng).
# Adapter trả: detail dict {title,author,description,cover_url,...},
# toc list [{label, locked, ref}] (ref = dữ liệu để fetch chương),
# chap(book, detail, item) -> text thuần.
# ---------------------------------------------------------------------------
MTC_API = "http://api.mottruyen.com"
MTC_SECRET = "jD95wSNRZQ"  # sig chương trong extension TruyệnCV vBook (public)
ATP = "https://apptruyenchu.app"
ATP_HOME_TREE = ("%5B%22%22%2C%7B%22children%22%3A%5B%22__PAGE__%22%2C%7B%7D"
                 "%2Cnull%2Cnull%5D%7D%2Cnull%2Cnull%2Ctrue%5D")
_atp_action = {"id": "400d01a004c0ca007bde626a3b3185768e7ac2db38"}
_atp_action_lock = threading.Lock()
TCV = "https://truyencv.io"


class Client:
    def __init__(self):
        self.s = requests.Session()
        self.s.headers.update({"User-Agent": UA})

    def request(self, source, method, url, deadline=None, **kw):
        wait_circuit(source, deadline)
        sem = _semaphores.get(source)
        if sem:
            sem.acquire()
        try:
            r = self.s.request(method, url, timeout=40, **kw)
        finally:
            if sem:
                sem.release()
        if r.status_code in (429, 403):
            trip_circuit(source, r.status_code)
            raise CircuitError(f"HTTP {r.status_code} at {url[:120]}")
        return r

    def call(self, source, fn, deadline=None, attempts=4):
        """Retry lỗi mạng/circuit; LockedChapter và lỗi logic không retry."""
        last = None
        for attempt in range(attempts):
            try:
                return fn()
            except LockedChapter:
                raise
            except CircuitError as e:
                last = e
                wait_circuit(source, deadline)
            except (requests.RequestException, ValueError) as e:
                last = e
                if attempt < attempts - 1:
                    time.sleep(min(30, 3 * (2 ** attempt))
                               + random.uniform(0, 2))
        raise last

    # ---------------- MTC ----------------
    def mtc_detail_toc(self, book, deadline=None):
        sid = book["id"]

        def _detail():
            r = self.request(
                "mtc", "GET",
                f"{MTC_API}/story/?story_id={sid}&page_size=1&page_numer=1"
                f"&os=android&app_version=1.0.6", deadline=deadline)
            r.raise_for_status()
            return r.json().get("data") or {}

        def _toc():
            r = self.request(
                "mtc", "GET",
                f"{MTC_API}/listchap?story_id={sid}"
                f"&os=android&app_version=1.0.6", deadline=deadline)
            r.raise_for_status()
            j = r.json()
            return j.get("data") or []

        d = self.call("mtc", _detail, deadline)
        raw_toc = self.call("mtc", _toc, deadline)
        toc = []
        for ch in raw_toc:
            toc.append({"label": (ch.get("NAME") or "").strip(),
                        "locked": False, "ref": ch.get("ID"),
                        "order": ch.get("ORDER")})
        try:
            toc.sort(key=lambda c: float(c["order"]))
        except (TypeError, ValueError):
            pass
        for i, c in enumerate(toc, 1):
            if not c["label"]:
                c["label"] = f"Chương {i}"
        cover = d.get("IMG") or d.get("THUMB") or book.get("cover") or ""
        if "poster//" in cover:
            cover = ""
        detail = {"title": (d.get("NAME") or book["title"]).strip(),
                  "author": (d.get("AUTHOR") or book.get("author") or "").strip(),
                  "description": clean_text(d.get("DESC") or ""),
                  "cover_url": cover}
        return detail, toc

    def mtc_chap(self, book, detail, item, deadline=None):
        cid = item["ref"]

        def _get():
            tm = int(time.time())
            sig = hashlib.md5(
                f"0.{MTC_SECRET}.{tm}.{cid}".encode()).hexdigest()
            r = self.request(
                "mtc", "GET",
                f"{MTC_API}/chapter/?userid=0&sig={sig}&time={tm}"
                f"&chapter_id={cid}&os=android&app_version=1.0.6",
                deadline=deadline)
            r.raise_for_status()
            j = r.json()
            d = j.get("data") or {}
            if not d.get("CONTENT"):
                msg = str(j.get("errorMessage") or "")
                if any(w in msg.lower() for w in LOCK_WORDS):
                    raise LockedChapter(msg)
                raise ValueError(f"MTC chap trống: {msg[:120]}")
            return d

        d = self.call("mtc", _get, deadline)
        content = d.get("CONTENT") or ""
        content = re.sub(r"<p>\s*Người đăng:[^<]*</p>", "", content)
        return clean_text(content)

    # ---------------- AppTruyenPro ----------------
    def atp_detail_toc(self, book, deadline=None):
        slug = book["slug"]

        def _detail():
            r = self.request("apptruyenpro", "GET", f"{ATP}/truyen/{slug}",
                             deadline=deadline)
            r.raise_for_status()
            return r.text

        h = self.call("apptruyenpro", _detail, deadline)
        m = re.search(r'"bookId":"([0-9a-f]{24})"', h.replace('\\"', '"'))
        if not m:
            raise ValueError("ATP detail không có bookId")
        book_id = m.group(1)

        def dl(label):
            mm = re.search(label + r"</dt><dd[^>]*>([\s\S]*?)</dd>", h)
            return strip_tags(mm.group(1)) if mm else ""

        ld = None
        for raw in re.findall(
                r'<script type="application/ld\+json">([\s\S]*?)</script>', h):
            try:
                p = json.loads(raw)
                for it in (p if isinstance(p, list) else [p]):
                    if it.get("@type") == "Book":
                        ld = it
            except Exception:
                pass
        title = (ld or {}).get("name") or strip_tags(
            (re.search(r"<h1[^>]*>([\s\S]*?)</h1>", h) or [None, ""])[1])
        author = dl("Tác giả") or str(
            ((ld or {}).get("author") or {}).get("name", ""))
        dm = re.search(r'<p class="whitespace-pre-line[^"]*">([\s\S]*?)</p>', h)
        if dm:
            desc = clean_text(dm.group(1))
            if "_Giới thiệu_" in desc[:600]:
                desc = re.sub(r"^[\s\S]*?_Giới thiệu_\s*", "", desc, count=1)
        else:
            desc = str((ld or {}).get("description") or "")
        cover = str((ld or {}).get("image") or "")
        if not cover:
            cm = re.search(r"_next/image\?url=([^&\"]+)", h)
            if cm:
                from urllib.parse import unquote
                cover = unquote(cm.group(1))
        detail = {"title": (title or book["title"]).strip(),
                  "author": (author or book.get("author") or "").strip(),
                  "description": desc.strip(), "cover_url": cover,
                  "_html": h, "_book_id": book_id}
        toc = self._atp_toc(detail, deadline)
        return detail, toc

    def _atp_call_action(self, action_id, book_id, deadline=None):
        r = self.request("apptruyenpro", "POST", ATP + "/", deadline=deadline,
                         headers={
                             "Next-Action": action_id,
                             "Next-Router-State-Tree": ATP_HOME_TREE,
                             "Next-Url": "/",
                             "Content-Type": "text/plain;charset=UTF-8",
                             "Accept": "text/x-component",
                             "Origin": ATP, "Referer": ATP + "/", "RSC": "1"},
                         data=json.dumps([book_id]))
        if not r.ok:
            return None
        r.encoding = "utf-8"  # RSC không charset: ép UTF-8 tránh mojibake
        m = re.search(r'"a":"\$@(\d+)"', r.text)
        if not m:
            return None
        prefix = m.group(1) + ":"
        for line in r.text.split("\n"):
            if line.startswith(prefix):
                try:
                    return json.loads(line[len(prefix):])
                except Exception:
                    return None
        return None

    def _atp_discover_action(self, story_html, deadline=None):
        seen = set()
        for chunk in re.findall(r"/_next/static/chunks/[a-zA-Z0-9_\-]+\.js",
                                story_html):
            if chunk in seen:
                continue
            seen.add(chunk)
            try:
                r = self.request("apptruyenpro", "GET", ATP + chunk,
                                 deadline=deadline)
            except Exception:
                continue
            if "fetchChaptersOfBook" in r.text:
                m = re.search(r'"([0-9a-f]{42})"[^"]{0,80}'
                              r'"fetchChaptersOfBook"', r.text)
                if m:
                    return m.group(1)
        return None

    def _atp_toc(self, detail, deadline=None):
        book_id = detail["_book_id"]

        def _try():
            data = self._atp_call_action(_atp_action["id"], book_id, deadline)
            if isinstance(data, list):
                return data
            # Action ID đổi theo deploy: dò lại (1 thread dò, còn lại chờ).
            with _atp_action_lock:
                data = self._atp_call_action(_atp_action["id"], book_id,
                                             deadline)
                if isinstance(data, list):
                    return data
                fresh = self._atp_discover_action(detail["_html"], deadline)
                if fresh:
                    log(f"ATP action ID mới: {fresh}")
                    _atp_action["id"] = fresh
                    data = self._atp_call_action(fresh, book_id, deadline)
                    if isinstance(data, list):
                        return data
            raise ValueError("ATP toc server-action fail")

        data = self.call("apptruyenpro", _try, deadline, attempts=3)
        toc = [{"label": str(c.get("label") or f"Chương {c.get('number')}"),
                "locked": bool(c.get("isLock")),
                "ref": str(c.get("slugId") or ""),
                "order": c.get("number") or 0}
               for c in data if c.get("slugId")]
        toc.sort(key=lambda c: c["order"])
        return toc

    def atp_chap(self, book, detail, item, deadline=None):
        slug, chap_slug = book["slug"], item["ref"]

        def _get():
            r = self.request("apptruyenpro", "GET",
                             f"{ATP}/truyen/{slug}/{chap_slug}",
                             deadline=deadline)
            r.raise_for_status()
            return r.text

        h = self.call("apptruyenpro", _get, deadline)
        m = re.search(r"<h1[^>]*>([\s\S]*?)</h1>", h)
        title = strip_tags(m.group(1)) if m else ""
        best = ""
        for mm in re.finditer(
                r'<div class="reader-text[^"]*"[^>]*>([\s\S]*?)</div>', h):
            if len(mm.group(1)) > len(best):
                best = mm.group(1)
        text = clean_text(best)
        lines = text.split("\n")
        if lines and title and lines[0].strip().lower() == title.lower():
            text = "\n".join(lines[1:]).strip()
        return text

    # ---------------- TruyệnCV.io ----------------
    def tcv_detail_toc(self, book, deadline=None):
        slug = book["slug"]

        def _detail():
            r = self.request(
                "truyencv", "GET", f"{TCV}/wp-json/wp/v2/manga",
                deadline=deadline,
                params={"slug": slug,
                        "_embed": "wp:featuredmedia,author,wp:term"})
            r.raise_for_status()
            arr = r.json()
            if not arr:
                raise ValueError("TCV detail trống")
            return arr[0]

        m = self.call("truyencv", _detail, deadline)
        manga_id = m["id"]
        toc, page, total_pages = [], 1, None
        while page <= 1000:
            def _page(p=page):
                r = self.request(
                    "truyencv", "GET",
                    f"{TCV}/wp-json/initmanga/v1/chapters",
                    deadline=deadline,
                    params={"manga_id": manga_id, "per_page": 50,
                            "paged": p})
                r.raise_for_status()
                return r.json()

            root = self.call("truyencv", _page, deadline)
            items = root if isinstance(root, list) else (
                root.get("items") or root.get("data") or [])
            if isinstance(root, dict) and root.get("total_pages"):
                total_pages = int(root["total_pages"])
            if not items:
                break
            for o in items:
                lock_type = str(o.get("lock_type") or "").lower()
                purchased = o.get("is_purchased") in (True, "true", "True")
                toc.append({
                    "label": (o.get("title") or "").strip(),
                    "locked": bool(lock_type and lock_type != "none"
                                   and not purchased),
                    "ref": int(o["id"]), "order": o.get("number")})
            if total_pages is not None and page >= total_pages:
                break
            if total_pages is None and len(items) < 50:
                break
            page += 1
        try:
            toc.sort(key=lambda c: float(c["order"]))
        except (TypeError, ValueError):
            toc.reverse()
        for i, c in enumerate(toc, 1):
            if not c["label"]:
                c["label"] = f"Chương {c['order'] or i}"
        emb = m.get("_embedded") or {}
        author = ""
        for terms in emb.get("wp:term") or []:
            for t in terms:
                if t.get("taxonomy") == "author_tax":
                    author = t.get("name") or ""
        cover = ((emb.get("wp:featuredmedia") or [{}])[0]
                 ).get("source_url", "")
        detail = {
            "title": strip_tags((m.get("title") or {}).get("rendered", ""))
                     or book["title"],
            "author": (author or book.get("author") or "").strip(),
            "description": clean_text(
                (m.get("content") or {}).get("rendered", "")),
            "cover_url": cover}
        return detail, toc

    def tcv_chap(self, book, detail, item, deadline=None):
        cid = item["ref"]

        def _get():
            r = self.request(
                "truyencv", "GET",
                f"{TCV}/wp-json/initmanga/v1/chapter/{cid}",
                deadline=deadline)
            if r.status_code in (401, 403):
                raise LockedChapter(f"HTTP {r.status_code}")
            r.raise_for_status()
            return r.json()

        obj = self.call("truyencv", _get, deadline)
        data = obj.get("data") or obj.get("chapter") or obj
        lock_type = str(data.get("lock_type")
                        or obj.get("lock_type") or "").lower()
        if lock_type and lock_type != "none":
            raise LockedChapter(lock_type)
        body = (data.get("content") or data.get("body")
                or obj.get("content") or "")
        return clean_text(body)

    # ---------------- dispatch ----------------
    def detail_toc(self, book, deadline=None):
        fn = {"mtc": self.mtc_detail_toc,
              "apptruyenpro": self.atp_detail_toc,
              "truyencv": self.tcv_detail_toc}[book["source"]]
        return fn(book, deadline)

    def chap(self, book, detail, item, deadline=None):
        fn = {"mtc": self.mtc_chap, "apptruyenpro": self.atp_chap,
              "truyencv": self.tcv_chap}[book["source"]]
        return fn(book, detail, item, deadline)

    def fetch_cover_png(self, cover_url):
        if not cover_url:
            return None
        try:
            r = self.s.get(cover_url, timeout=40)
            if r.status_code == 200 and len(r.content) > 1000:
                return to_png(r.content)
            log(f"  cover HTTP {r.status_code} {len(r.content)}B {cover_url[:90]}")
        except Exception as e:
            log(f"  cover lỗi: {e}")
        return None


# ---------------------------------------------------------------------------
# Storage: local dir / bucket mount (/data) / HF bucket API.
# ---------------------------------------------------------------------------
class LocalStorage:
    def __init__(self, root):
        self.root = Path(root)
        self._lock = threading.RLock()

    def _dir(self, prefix, folder):
        return self.root / prefix / folder

    def existing_files(self, prefix, folder):
        d = self._dir(prefix, folder)
        return ({p.name for p in d.iterdir() if p.is_file()}
                if d.exists() else set())

    def write_story_file(self, prefix, folder, name, data):
        d = self._dir(prefix, folder)
        d.mkdir(parents=True, exist_ok=True)
        tmp = d / f".{name}.{threading.get_ident()}.tmp"
        if isinstance(data, str):
            tmp.write_text(data, encoding="utf-8")
        else:
            tmp.write_bytes(data)
        tmp.replace(d / name)

    def exists(self, rel):
        return (self.root / rel).exists()

    def read_json(self, rel):
        try:
            return json.loads((self.root / rel).read_text(encoding="utf-8"))
        except Exception:
            return None

    def write_json(self, rel, obj, flush=False):
        with self._lock:
            p = self.root / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            tmp = p.with_name(f".{p.name}.{threading.get_ident()}.tmp")
            tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1),
                           encoding="utf-8")
            tmp.replace(p)

    def flush(self):
        pass


class BucketStorage:
    """Stage local, flush theo lô batch_bucket_files (dedupe theo remote,
    xoá file stage sau flush để không đầy đĩa runner)."""

    def __init__(self, token, staging):
        from huggingface_hub import HfApi
        self.token = token
        self.api = HfApi(token=token)
        self.staging = Path(staging)
        self.staging.mkdir(parents=True, exist_ok=True)
        self._pending = []          # [(local_path, remote_path)]
        self._existing_cache = {}
        self._last_flush = time.time()
        self._lock = threading.RLock()
        self._flush_lock = threading.Lock()

    def existing_files(self, prefix, folder):
        key = (prefix, folder)
        if key not in self._existing_cache:
            from huggingface_hub import list_bucket_tree
            names = set()
            try:
                for e in list_bucket_tree(
                        BUCKET, prefix=f"{prefix}/{folder}/",
                        recursive=False, token=self.token):
                    p = getattr(e, "path", "")
                    if p:
                        names.add(p.split("/")[-1])
            except Exception as e:
                log(f"  list existing failed {folder}: {e}")
            self._existing_cache[key] = names
        return set(self._existing_cache[key])

    def _stage(self, remote, data):
        # File stage duy nhất cho mỗi lần ghi: remote lặp lại (progress,
        # info.json) từ nhiều luồng không được dùng chung 1 đường dẫn local,
        # vì flush xoá file sau upload -> lần flush sau dính
        # FileNotFoundError và đầu độc cả lô (failed hàng loạt 18/12).
        local = self.staging / "_files" / uuid.uuid4().hex
        local.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(data, str):
            local.write_text(data, encoding="utf-8")
        else:
            local.write_bytes(data)
        with self._lock:
            self._pending.append((str(local), remote))
            need_flush = (len(self._pending) >= FLUSH_EVERY_FILES
                          or time.time() - self._last_flush
                          >= FLUSH_EVERY_SECONDS)
        if need_flush:
            self.flush()

    def write_story_file(self, prefix, folder, name, data):
        with self._lock:
            self._existing_cache.setdefault((prefix, folder), set()).add(name)
        self._stage(f"{prefix}/{folder}/{name}", data)

    def exists(self, rel):
        from huggingface_hub import list_bucket_tree
        try:
            for e in list_bucket_tree(BUCKET, prefix=rel, recursive=False,
                                      token=self.token):
                if getattr(e, "path", "") == rel:
                    return True
        except Exception:
            pass
        return False

    def read_json(self, rel):
        import tempfile
        tmp = Path(tempfile.mkdtemp()) / "x.json"
        try:
            self.api.download_bucket_files(BUCKET, [(rel, str(tmp))])
            return json.loads(tmp.read_text(encoding="utf-8"))
        except Exception:
            return None

    def write_json(self, rel, obj, flush=False):
        self._stage(rel, json.dumps(obj, ensure_ascii=False, indent=1))
        if flush:
            self.flush()

    def flush(self):
        with self._flush_lock:
            with self._lock:
                if not self._pending:
                    return
                pending, self._pending = self._pending, []
            # Dedupe theo remote, giữ bản mới nhất (info/progress ghi đè).
            seen, adds = set(), []
            for local, remote in reversed(pending):
                if remote not in seen:
                    seen.add(remote)
                    adds.append((local, remote))
            adds.reverse()
            # File stage mất tích không được đầu độc cả lô: bỏ riêng file
            # đó (ghi log rõ), phần còn lại vẫn upload.
            present = [(local, remote) for local, remote in adds
                       if os.path.exists(local)]
            if len(present) != len(adds):
                log(f"  flush: bỏ {len(adds) - len(present)} file stage "
                    f"mất tích: {[r for l, r in adds if not os.path.exists(l)][:5]}")
                adds = present
                if not adds:
                    return
            from huggingface_hub import batch_bucket_files
            for attempt in range(3):
                try:
                    batch_bucket_files(BUCKET, add=adds, token=self.token)
                    break
                except Exception as e:
                    log(f"  flush lỗi lần {attempt + 1}: {e}")
                    if attempt == 2:
                        with self._lock:
                            self._pending = adds + self._pending
                        raise
                    time.sleep(5 * (attempt + 1) + random.uniform(0, 3))
            self._last_flush = time.time()
            for local, _ in adds:
                try:
                    os.unlink(local)
                except OSError:
                    pass
            log(f"  flushed {len(adds)} files -> bucket")


# ---------------------------------------------------------------------------
# Plan + phân lát
# ---------------------------------------------------------------------------
def load_bundled_plan():
    here = Path(__file__).resolve().parent
    gz = here / "plan.json.gz"
    if gz.exists():
        return json.loads(gzip.decompress(gz.read_bytes()).decode("utf-8"))
    b64 = here / "plan.json.gz.b64"  # Space commit API từ chối binary
    if b64.exists():
        import base64
        raw = base64.b64decode(b64.read_text())
        return json.loads(gzip.decompress(raw).decode("utf-8"))
    return json.loads((here / "plan.json").read_text(encoding="utf-8"))


def load_plan(storage, seed_allowed=False, poll_seconds=0):
    """Ưu tiên _catalog_3kho/stories.json trong bucket; chưa có thì dùng
    plan đóng gói kèm và seed lên bucket (chỉ lane được phép seed)."""
    rel = f"{CATALOG_DIR}/stories.json"
    deadline = time.time() + poll_seconds
    while True:
        cached = storage.read_json(rel)
        stories = (cached or {}).get("stories") if isinstance(cached, dict) \
            else cached
        if stories and len(stories) >= 20000:
            log(f"plan từ bucket {rel}: {len(stories)} truyện")
            return stories
        if time.time() >= deadline:
            break
        time.sleep(10)
    plan = load_bundled_plan()
    stories = plan["stories"] if isinstance(plan, dict) else plan
    log(f"plan đóng gói kèm: {len(stories)} truyện")
    if seed_allowed:
        try:
            storage.write_json(rel, plan, flush=True)
            log(f"đã seed plan lên bucket {rel}")
        except Exception as e:
            log(f"seed plan lỗi (vẫn chạy bằng plan kèm): {e}")
    return stories


def lane_books(books, lane, lanes=TOTAL_LANES):
    """Greedy bin-packing theo chapters_est (thiếu -> 300): lát rời nhau,
    cân bằng tổng chương. Trong lát: Hoàn Thành trước, chương giảm dần."""
    if not 0 <= lane < lanes:
        raise ValueError(f"lane {lane} ngoài 0..{lanes - 1}")
    ordered = sorted(
        books,
        key=lambda b: (-(b.get("chapters_est") or 300), b["source"],
                       str(b.get("id") or b.get("slug"))))
    bins = [[] for _ in range(lanes)]
    loads = [0] * lanes
    for b in ordered:
        i = min(range(lanes), key=lambda j: (loads[j], j))
        bins[i].append(b)
        loads[i] += b.get("chapters_est") or 300
    mine = bins[lane]
    mine.sort(key=lambda b: (0 if b.get("status") == "Hoàn Thành" else 1,
                             -(b.get("chapters_est") or 300)))
    log(f"lát {lane}/{lanes}: {len(mine)} truyện, "
        f"~{loads[lane]} chương ước tính "
        f"(toàn fleet min {min(loads)} / max {max(loads)})")
    return mine


# ---------------------------------------------------------------------------
# Tải 1 truyện
# ---------------------------------------------------------------------------
def download_story(client, storage, book, prior_rec=None,
                   save_progress=None, deadline=None):
    key = story_key(book)
    prefix = story_prefix(book)
    folder = safe_name(book["title"])
    base_rec = {"title": book["title"], "source": book["source"],
                "id": book.get("id"), "slug": book.get("slug"),
                "folder": folder, "prefix": prefix,
                "status_label": book.get("status")}
    existing = storage.existing_files(prefix, folder)
    if existing and not prior_rec:
        log(f"SKIP folder đã có (kho cũ, không ghi đè): {prefix}/{folder} "
            f"({len(existing)} file)")
        return {**base_rec, "status": "skipped_existing",
                "chapters": 0, "toc_total": None,
                "error": "folder đã tồn tại trước khi tải",
                "updated_at": datetime.now(timezone.utc).isoformat()}
    log(f"== [{book['source']}] {book['title']} -> {prefix}/{folder}")
    detail, toc = client.detail_toc(book, deadline)
    title = (detail.get("title") or book["title"]).strip()
    existing_idx = set()
    for name in existing:
        m = re.match(r"(\d+) - .*\.txt$", name)
        if m:
            existing_idx.add(int(m.group(1)))
    log(f"  toc {len(toc)} chương, đã có sẵn {len(existing_idx)} file, "
        f"khoá {sum(1 for c in toc if c['locked'])}")

    # info.json + cover.png ngay đầu truyện; progress in_progress làm mốc
    # resume (phân biệt folder của mình với folder kho cũ).
    cover_missing = "cover.png" not in existing
    if cover_missing:
        cover_url = detail.get("cover_url") or book.get("cover") or ""
        if "poster//" in cover_url:  # MTC slug rỗng: cover hỏng phía nguồn
            cover_url = ""
        png = client.fetch_cover_png(cover_url)
        if png:
            storage.write_story_file(prefix, folder, "cover.png", png)
            cover_missing = False
        else:
            log("  cover MISSING (ghi defect), vẫn ghi info+chương")
    toc_labels = [c["label"] for c in toc]

    def write_info(labels):
        storage.write_story_file(prefix, folder, "info.json", json.dumps({
            "title": title,
            "author": (detail.get("author") or book.get("author")
                       or "").strip(),
            "description": detail.get("description") or "",
            "status": book.get("status"),
            "cover": "cover.png",
            "total_chapters": len(toc),
            "chapters": labels,
        }, ensure_ascii=False, indent=2))

    write_info(toc_labels)
    if save_progress:
        save_progress({**base_rec, "status": "in_progress",
                       "toc_total": len(toc),
                       "updated_at": datetime.now(timezone.utc).isoformat()})

    labels, skipped_locked, skipped_empty, failed, new = [], [], [], [], 0
    for idx, item in enumerate(toc, 1):
        if deadline and time.time() > deadline:
            storage.flush()
            raise DeadlineExceeded("hết ngân sách thời gian giữa truyện")
        label = item["label"]
        if item["locked"]:
            skipped_locked.append(idx)
            continue
        if idx in existing_idx:
            labels.append(label)
            continue
        try:
            text = client.chap(book, detail, item, deadline)
        except LockedChapter as e:
            skipped_locked.append(idx)
            log(f"  ch {idx} khoá/VIP, bỏ qua: {e}")
            continue
        except DeadlineExceeded:
            raise
        except Exception as e:
            failed.append({"number": idx, "error": str(e)[:200]})
            log(f"  ch {idx} FAILED sau retry: {e}")
            continue
        lines = text.split("\n")
        if lines and label and lines[0].strip() == label:
            text = "\n".join(lines[1:]).strip()
        if len(text) < 30:
            if any(w in text.lower() for w in LOCK_WORDS):
                skipped_locked.append(idx)
            else:
                skipped_empty.append(idx)
            continue
        labels.append(label)
        storage.write_story_file(prefix, folder,
                                 chapter_filename(idx, label), text)
        new += 1
        if new % 100 == 0:
            log(f"  ...+{new} chương mới ({book['title'][:40]})")

    write_info(labels)
    rec = {**base_rec, "title": title,
           "chapters": len(labels), "new_chapters": new,
           "toc_total": len(toc),
           "skipped_locked": skipped_locked,
           "skipped_empty": skipped_empty,
           "cover_missing": cover_missing,
           "updated_at": datetime.now(timezone.utc).isoformat()}
    if failed:
        rec.update(status="failed", failed=failed[:20],
                   error=f"{len(failed)} chương lỗi: {failed[:3]}")
    elif skipped_locked or skipped_empty or not labels:
        rec.update(status="partial", error=None)
    else:
        rec.update(status="done", error=None)
    log(f"  {rec['status'].upper()}: {len(labels)}/{len(toc)} chương "
        f"(+{new} mới), locked {len(skipped_locked)}, "
        f"empty {len(skipped_empty)}, failed {len(failed)}, "
        f"cover_missing={cover_missing}")
    return rec


def run_books(storage, books, progress, progress_rel,
              max_stories=0, deadline=None, stop_flag=None, threads=6):
    stories = progress.setdefault("stories", {})
    todo = [b for b in books
            if (stories.get(story_key(b)) or {}).get("status")
            not in ("done", "partial", "skipped_existing")]
    if max_stories:
        todo = todo[:max_stories]
    threads = max(1, min(int(threads or 1), len(todo) or 1))
    log(f"run_books: {len(todo)} truyện cần chạy, {threads} luồng truyện")
    q = queue.Queue()
    for b in todo:
        q.put(b)
    state = {"ran": 0, "stopped": False}
    lock = threading.Lock()

    def save_progress():
        progress["updated_at"] = datetime.now(timezone.utc).isoformat()
        progress["circuit_hits"] = circuit_hits()
        try:
            storage.write_json(progress_rel, progress)
        except Exception as e:
            log(f"ghi progress lỗi (resume bằng file đã có): {e}")

    def worker(wid):
        client = Client()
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
            key = story_key(book)
            prior = stories.get(key)

            def _save_start(rec):
                with lock:
                    stories[key] = rec
                    save_progress()

            try:
                rec = download_story(client, storage, book, prior_rec=prior,
                                     save_progress=_save_start,
                                     deadline=deadline)
            except DeadlineExceeded as e:
                log(f"DEADLINE luồng {wid}: {e} (giữ in_progress, resume sau)")
                with lock:
                    state["stopped"] = True
                    save_progress()
                q.task_done()
                return
            except Exception as e:
                rec = {"title": book["title"], "source": book["source"],
                       "id": book.get("id"), "slug": book.get("slug"),
                       "folder": safe_name(book["title"]),
                       "prefix": story_prefix(book), "status": "failed",
                       "error": str(e)[:300],
                       "updated_at": datetime.now(timezone.utc).isoformat()}
                log(f"FAILED {book['title']}: {e}")
            with lock:
                stories[key] = rec
                state["ran"] += 1
                save_progress()
            q.task_done()

    for pass_no in range(3):
        if pass_no:
            retry = [b for b in todo
                     if (stories.get(story_key(b)) or {}).get("status")
                     not in ("done", "partial", "skipped_existing",
                             "in_progress")]
            if not retry or state["stopped"] or (stop_flag and stop_flag()):
                break
            if deadline and time.time() > deadline:
                break
            log(f"Retry pass {pass_no + 1}: {len(retry)} truyện failed, "
                f"nghỉ {20 * pass_no}s")
            time.sleep(20 * pass_no)
            for b in retry:
                q.put(b)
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
    with lock:
        save_progress()
    try:
        storage.flush()
    except Exception:
        pass
    return state["ran"], state["stopped"]


def progress_summary(progress, catalog_len=None):
    stories = (progress or {}).get("stories") or {}
    counts, chapters, locked, empty = {}, 0, 0, 0
    for r in stories.values():
        counts[r.get("status")] = counts.get(r.get("status"), 0) + 1
        chapters += r.get("chapters") or 0
        locked += len(r.get("skipped_locked") or [])
        empty += len(r.get("skipped_empty") or [])
    return {"catalog": catalog_len, "counts": counts, "chapters": chapters,
            "skipped_locked": locked, "skipped_empty": empty,
            "tracked": len(stories)}
