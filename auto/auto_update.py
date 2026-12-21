#!/usr/bin/env python3
"""Tool AUTO cập nhật kho truyện NovelBook (Young chốt 2026-12-18).

Chạy trên GitHub Actions mỗi 6 giờ (workflow auto-update.yml), code chỉ
sống trên GitHub. Mỗi lượt:
  1. Quét catalog 4 nguồn: Tàng Thư Viện (extension vBook ORG qua
     tangthuvien.py ở gốc repo), MTC (api.mottruyen.com), AppTruyenPro
     (apptruyenchu.app), TruyệnCV.io (WP REST). Adapter detail/toc/chap
     của 3 nguồn sau tái dùng download3kho/download3kho.py.
  2. Đối chiếu state trong bucket _catalog_auto/state.json.gz
     (key = tên truyện chuẩn hoá bỏ dấu/case/dấu câu) + listing folder
     KhoTruyen/DaXong|DangRa. Lần đầu chưa có state: dựng từ listing +
     progress cũ _catalog_3kho/_catalog_tangthuvien* (source, số chương).
  3. Truyện mới -> tải toàn bộ; truyện có chương mới -> tải bù chương
     thiếu theo số thứ tự, không ghi đè chương đã có; DangRa -> Hoàn
     Thành thì chuyển folder sang DaXong (copy xet_hash + xoá, verify
     đếm file), DaXong -> Đang Ra trở lại thì chuyển về DangRa.
  4. Chương khoá/VIP/coin/login: KHÔNG bypass. Truyện đã có trong kho
     mà nguồn của nó xuất hiện chương khoá -> xoá toàn bộ folder khỏi
     bucket + banned vĩnh viễn theo key. Truyện mới: nguồn bị khoá bị
     banned theo key+source và thử nguồn ứng viên tiếp theo; mọi nguồn
     đều khoá -> banned key, không tải gì. Chương trống/ảnh/placeholder
     ghi skipped (thử lại sau 30 ngày), truyện partial vẫn giữ.
  5. Dedupe trùng tên chuẩn hoá chỉ giữ 1 bản: ưu tiên bản dịch
     AppTruyenPro > TruyệnCV.io > Tàng Thư Viện > MTC (convert), trong
     cùng nguồn lấy bản nhiều chương nhất. Truyện đã có giữ nguồn cũ
     (tránh lệch đánh số chương) trừ khi nguồn cũ biến mất khỏi catalog.
  6. Giới hạn mỗi lượt max_stories/max_chapters/max_minutes; phần còn
     lại lưu state.pending cho lượt sau. Báo cáo
     _catalog_auto/reports/<timestamp>.json + latest.json.

Nguồn lỗi (429/403/parse/count bất thường) chỉ bị bỏ qua trong lượt đó,
không crash toàn bộ và không suy diễn truyện của nguồn đó đã bị xoá.
"""
import argparse
import gzip
import html as htmlmod
import io
import json
import math
import os
import random
import re
import sys
import threading
import time
import unicodedata
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "download3kho"))

BUCKET = "uri410/NovelBook_TruyenCloud"
STATE_REL = "_catalog_auto/state.json.gz"
STATE_PREV_REL = "_catalog_auto/state-prev.json.gz"
REPORT_DIR = "_catalog_auto/reports"
MODES = ("DaXong", "DangRa")
STATUS_OF_MODE = {"DaXong": "Hoàn Thành", "DangRa": "Đang Ra"}
MODE_OF_STATUS = {"Hoàn Thành": "DaXong", "Đang Ra": "DangRa"}
SOURCE_PRIORITY = {"apptruyenpro": 0, "truyencv": 1, "tangthuvien": 2,
                   "mtc": 3}
# Ngưỡng sanity: catalog nhỏ hơn ngưỡng = parse/hỏng phía nguồn, bỏ qua
# nguồn trong lượt (tránh hành động hàng loạt trên dữ liệu sai).
MIN_CATALOG = {"mtc": 20000, "apptruyenpro": 4000, "truyencv": 1000,
               "tangthuvien": 4000}
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")
LOCK_WORDS = ("khoá", "khóa", "vip", "lock", "trả phí", "mua chương",
              "coin", "đăng nhập để đọc", "nạp tiền", "mở khoá", "mở khóa")


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def now_iso():
    return datetime.now(timezone.utc).isoformat()


class LockedStory(Exception):
    """Truyện có chương khoá/VIP/coin/login ở nguồn đang xét."""


class EmptyChapter(Exception):
    pass


class SourceError(Exception):
    pass


# ---------------------------------------------------------------------------
# Chuẩn hoá tên / filename / text
# ---------------------------------------------------------------------------
def clean_title(name):
    return re.sub(r"^\[[^\]]+\]\s*", "", str(name or "").strip()).strip()


def norm_key(title):
    s = clean_title(title).lower().replace("đ", "d")
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = re.sub(r"[^a-z0-9]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def safe_name(title, max_bytes=180):
    s = re.sub(r'[\\/:*?"<>|\x00-\x1f]', " ", clean_title(title) or "Truyen")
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
    return re.sub(r"\n{3,}", "\n\n", text).strip()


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
# Circuit breaker + throttle theo nguồn (catalog scan dùng riêng; adapter
# download3kho/tangthuvien có circuit riêng cho chap).
# ---------------------------------------------------------------------------
_circuits = {}
_circuits_lock = threading.Lock()
_throttles = {}
_throttles_lock = threading.Lock()


def trip_circuit(source, status):
    with _circuits_lock:
        c = _circuits.setdefault(source, {"until": 0.0, "strikes": 0,
                                          "hits": 0})
        c["strikes"] += 1
        c["hits"] += 1
        backoff = min(300, 30 * (2 ** min(c["strikes"] - 1, 4)))
        c["until"] = time.time() + backoff + random.uniform(0, 10)
    log(f"CIRCUIT BREAKER {source} HTTP {status}: pause {backoff}s "
        f"(lần {c['hits']})")
    return backoff


def wait_circuit(source, deadline=None):
    while True:
        with _circuits_lock:
            wait = _circuits.get(source, {}).get("until", 0.0) - time.time()
        if wait <= 0:
            return
        if deadline and time.time() + wait > deadline:
            raise SourceError(f"{source}: circuit pause vượt deadline")
        time.sleep(min(wait, 5))


def throttle(source, interval):
    with _throttles_lock:
        state = _throttles.setdefault(source, {"next": 0.0,
                                               "lock": threading.Lock()})
    with state["lock"]:
        now = time.time()
        wait = state["next"] - now
        state["next"] = max(now, state["next"]) + interval
    if wait > 0:
        time.sleep(wait)


def http_get(source, url, deadline=None, interval=0.2, attempts=4, **kw):
    """GET có throttle + circuit-breaker 429/403 + backoff. Trả Response."""
    last = None
    for attempt in range(attempts):
        wait_circuit(source, deadline)
        throttle(source, interval)
        try:
            r = requests.get(url, headers={"User-Agent": UA}, timeout=40,
                             **kw)
        except requests.RequestException as e:
            last = e
            time.sleep(min(30, 3 * (2 ** attempt)) + random.uniform(0, 2))
            continue
        if r.status_code in (429, 403):
            trip_circuit(source, r.status_code)
            last = SourceError(f"HTTP {r.status_code} {url[:100]}")
            continue
        if r.status_code >= 500:
            last = SourceError(f"HTTP {r.status_code} {url[:100]}")
            time.sleep(min(30, 3 * (2 ** attempt)) + random.uniform(0, 2))
            continue
        return r
    raise SourceError(f"{source} GET fail sau {attempts} lần: {last}")


# ---------------------------------------------------------------------------
# Bucket storage (HF bucket API qua huggingface_hub)
# ---------------------------------------------------------------------------
class Bucket:
    def __init__(self, token):
        from huggingface_hub import HfApi
        self.token = token
        self.api = HfApi(token=token)
        self._pending = []  # [(bytes, remote)]
        self._lock = threading.RLock()
        self._last_flush = time.time()
        self.files_added = 0
        self.files_deleted = 0

    # -- list --
    def list_prefix(self, prefix, recursive=False):
        from huggingface_hub import list_bucket_tree
        return list(list_bucket_tree(BUCKET, prefix=prefix,
                                     recursive=recursive,
                                     token=self.token))

    def list_folders(self, mode):
        prefix = f"KhoTruyen/{mode}/"
        out = []
        for e in self.list_prefix(prefix, recursive=False):
            p = getattr(e, "path", "")
            if p.startswith(prefix) and "/" not in p[len(prefix):]:
                out.append(p[len(prefix):])
        return out

    def list_story_files(self, mode, folder):
        prefix = f"KhoTruyen/{mode}/{folder}/"
        files = []
        for e in self.list_prefix(prefix, recursive=True):
            p = getattr(e, "path", "")
            if p.startswith(prefix) and getattr(e, "type", "file") == "file":
                files.append(e)
        return files

    def bucket_info(self):
        try:
            info = self.api.bucket_info(BUCKET)
            return {"total_files": getattr(info, "total_files", None)
                    or getattr(info, "totalFiles", None),
                    "size": getattr(info, "size", None)}
        except Exception as e:
            log(f"bucket_info lỗi: {e}")
            return {}

    # -- read --
    def read_bytes(self, rel):
        import tempfile
        tmp = Path(tempfile.mkdtemp()) / "x.bin"
        try:
            self.api.download_bucket_files(BUCKET, [(rel, str(tmp))],
                                           raise_on_missing_files=True)
            return tmp.read_bytes()
        except Exception:
            return None

    def read_json(self, rel):
        raw = self.read_bytes(rel)
        if raw is None:
            return None
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception:
            return None

    def read_many_json(self, rels):
        """Tải nhiều file JSON nhỏ trong 1 lần gọi batch download."""
        import tempfile
        out = {}
        if not rels:
            return out
        tmpdir = Path(tempfile.mkdtemp())
        pairs, paths = [], {}
        for i, rel in enumerate(rels):
            local = tmpdir / f"{i}.json"
            pairs.append((rel, str(local)))
            paths[rel] = local
        try:
            self.api.download_bucket_files(BUCKET, pairs)
        except Exception as e:
            log(f"read_many_json lỗi (đọc lẻ từng file): {e}")
            for rel in rels:
                obj = self.read_json(rel)
                if obj is not None:
                    out[rel] = obj
            return out
        for rel, local in paths.items():
            try:
                out[rel] = json.loads(local.read_text(encoding="utf-8"))
            except Exception:
                pass
        return out

    # -- write --
    def stage(self, remote, data):
        if isinstance(data, str):
            data = data.encode("utf-8")
        with self._lock:
            self._pending.append((data, remote))
            need = (len(self._pending) >= 100
                    or time.time() - self._last_flush >= 60)
        if need:
            self.flush()

    def flush(self):
        with self._lock:
            if not self._pending:
                return
            pending, self._pending = self._pending, []
        seen, adds = set(), []
        for data, remote in reversed(pending):
            if remote not in seen:
                seen.add(remote)
                adds.append((data, remote))
        adds.reverse()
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
        self.files_added += len(adds)
        log(f"  flushed {len(adds)} files -> bucket")

    def write_bytes_now(self, remote, data):
        if isinstance(data, str):
            data = data.encode("utf-8")
        from huggingface_hub import batch_bucket_files
        batch_bucket_files(BUCKET, add=[(data, remote)], token=self.token)
        self.files_added += 1

    def copy_files(self, copies):
        """copies: [(xet_hash, dest)] server-side, chunk 500."""
        from huggingface_hub import batch_bucket_files
        for i in range(0, len(copies), 500):
            chunk = [("bucket", BUCKET, h, dest)
                     for h, dest in copies[i:i + 500]]
            batch_bucket_files(BUCKET, copy=chunk, token=self.token)
            self.files_added += len(chunk)

    def delete_files(self, paths):
        from huggingface_hub import batch_bucket_files
        for i in range(0, len(paths), 500):
            chunk = paths[i:i + 500]
            batch_bucket_files(BUCKET, delete=chunk, token=self.token)
            self.files_deleted += len(chunk)

    def xet_hash_of(self, rel):
        for e in self.list_prefix(rel, recursive=False):
            if getattr(e, "path", "") == rel:
                return getattr(e, "xet_hash", None) or getattr(
                    e, "xetHash", None)
        return None


# ---------------------------------------------------------------------------
# Quét catalog 4 nguồn. Entry chuẩn hoá:
# {source, source_id, title, author, status|None, chapters|None, cover,
#  slug, link, modified}
# status None = nguồn không khẳng định (MTC tạm dừng, TCV hiatus): giữ
# nguyên mode hiện tại, truyện mới xếp DangRa.
# ---------------------------------------------------------------------------
def scan_mtc(deadline):
    """filter sort=0 (mới cập nhật) toàn bộ + tập ID status=1/2.
    PROCESS cho số chương mới nhất; status chỉ suy từ tập ID
    (1=Đang Ra, 2=Hoàn Thành, còn lại None/tạm dừng)."""
    base = ("http://api.mottruyen.com/filter?totalchapter=0&cat=0&date=0"
            "&kind=0&sort=0&os=android&app_version=1.0.6")

    def fetch(status, page):
        r = http_get("mtc", f"{base}&status={status}&page={page}",
                     deadline=deadline, interval=0.1)
        r.raise_for_status()
        j = r.json()
        if j.get("success") != 1:
            raise SourceError(f"MTC success={j.get('success')}")
        return j

    def scan_status(status):
        first = fetch(status, 1)
        total = int(first["pager"]["total_count"])
        pages = math.ceil(total / 20)
        rows = {1: first.get("data") or []}
        log(f"  mtc status={status}: {total} truyện, {pages} trang")
        with ThreadPoolExecutor(max_workers=6) as ex:
            futs = {ex.submit(fetch, status, p): p
                    for p in range(2, pages + 1)}
            for fut in as_completed(futs):
                rows[futs[fut]] = fut.result().get("data") or []
        return total, rows

    total_all, rows_all = scan_status(0)
    _, rows_st1 = scan_status(1)
    _, rows_st2 = scan_status(2)
    st1 = {str(it["ID"]) for rows in rows_st1.values() for it in rows}
    st2 = {str(it["ID"]) for rows in rows_st2.values() for it in rows}
    entries, seen = {}, set()
    for page in sorted(rows_all):
        for it in rows_all[page]:
            sid = str(it["ID"])
            if sid in seen:
                continue
            seen.add(sid)
            proc = str(it.get("PROCESS") or "")
            m = re.search(r"(\d+)\s*$", proc)
            thumb = it.get("THUMB") or ""
            slug_m = re.search(r"/poster/([^/]+)/", thumb)
            cover = (f"https://static.cdnno.com/poster/{slug_m.group(1)}"
                     f"/150.jpg") if slug_m else ""
            entries[sid] = {
                "source": "mtc", "source_id": sid, "id": int(sid),
                "slug": slug_m.group(1) if slug_m else None,
                "title": clean_title(it.get("NAME")),
                "author": (it.get("AUTHOR") or "").strip(),
                "status": ("Hoàn Thành" if sid in st2 else
                           "Đang Ra" if sid in st1 else None),
                "chapters": int(m.group(1)) if m else None,
                "cover": cover, "link": None, "modified": None}
    log(f"  mtc catalog: {len(entries)} truyện (total_count {total_all}, "
        f"Đang Ra {len(st1)}, Hoàn Thành {len(st2)})")
    return list(entries.values())


def _atp_parse_cards(html_text):
    cards = []
    for slug, body in re.findall(
            r'<li><a class="group block" href="/truyen/([^"]+)">'
            r'([\s\S]*?)</a></li>', html_text):
        alt = re.search(r'alt="([^"]+)"', body)
        title = htmlmod.unescape(alt.group(1)) if alt else ""
        text = htmlmod.unescape(re.sub(r"<[^>]+>", "|", body))
        parts = [p.strip() for p in text.split("|") if p.strip()]
        chapters = None
        author = ""
        for p in parts:
            m = re.match(r"^([\d.]+)\s*ch\b", p)
            if m:
                chapters = int(m.group(1).replace(".", ""))
            elif clean_title(p) != clean_title(title) and not author:
                author = p
        if title:
            cards.append({"slug": slug, "title": clean_title(title),
                          "raw_title": title, "author": author,
                          "chapters": chapters})
    return cards


def scan_apptruyenpro(deadline):
    """GET /truyen?page=N (20/trang, tổng in trên trang) +
    /truyen?status=COMPLETED&page=N cho tập Hoàn Thành."""
    def fetch(url):
        r = http_get("apptruyenpro", url, deadline=deadline, interval=0.25)
        r.raise_for_status()
        r.encoding = "utf-8"
        return r.text

    first = fetch("https://apptruyenchu.app/truyen?page=1")
    m = re.search(r"([\d.]+)<!-- -->\s*truyện", first) or re.search(
        r"([\d.]+)\s*truyện", first)
    total = int(m.group(1).replace(".", "")) if m else None
    pages = math.ceil(total / 20) if total else 400
    log(f"  apptruyenpro: tổng {total}, quét {pages} trang")
    htmls = {1: first}
    with ThreadPoolExecutor(max_workers=3) as ex:
        futs = {ex.submit(fetch, f"https://apptruyenchu.app/truyen?page={p}"):
                p for p in range(2, pages + 1)}
        for fut in as_completed(futs):
            htmls[futs[fut]] = fut.result()
    entries = {}
    for page in sorted(htmls):
        for c in _atp_parse_cards(htmls[page]):
            entries.setdefault(c["slug"], c)
    # Tập Hoàn Thành
    completed = set()
    cfirst = fetch("https://apptruyenchu.app/truyen?status=COMPLETED&page=1")
    cm = re.search(r"([\d.]+)<!-- -->\s*truyện", cfirst)
    ctotal = int(cm.group(1).replace(".", "")) if cm else 0
    cpages = math.ceil(ctotal / 20) if ctotal else 1
    chtmls = {1: cfirst}
    with ThreadPoolExecutor(max_workers=3) as ex:
        futs = {ex.submit(
            fetch,
            f"https://apptruyenchu.app/truyen?status=COMPLETED&page={p}"): p
            for p in range(2, cpages + 1)}
        for fut in as_completed(futs):
            chtmls[futs[fut]] = fut.result()
    for page in sorted(chtmls):
        for c in _atp_parse_cards(chtmls[page]):
            completed.add(c["slug"])
            entries.setdefault(c["slug"], c)
    out = []
    for slug, c in entries.items():
        out.append({
            "source": "apptruyenpro", "source_id": slug, "id": None,
            "slug": slug, "title": c["title"], "author": c["author"],
            "status": "Hoàn Thành" if slug in completed else "Đang Ra",
            "chapters": c["chapters"], "cover": "",
            "link": f"https://apptruyenchu.app/truyen/{slug}",
            "modified": None})
    log(f"  apptruyenpro catalog: {len(out)} truyện "
        f"(Hoàn Thành {len(completed)})")
    return out


def scan_truyencv(deadline):
    """WP REST manga per_page=100; không có tổng chương -> dùng modified
    làm tín hiệu có chương mới, toc lúc xử lý mới biết số thật."""
    def fetch(page):
        r = http_get("truyencv", "https://truyencv.io/wp-json/wp/v2/manga",
                     deadline=deadline, interval=0.3,
                     params={"per_page": 100, "page": page,
                             "_fields": "id,slug,title,manga_status,"
                                        "modified"})
        r.raise_for_status()
        return r

    first = fetch(1)
    pages = int(first.headers.get("X-WP-TotalPages") or 1)
    total = first.headers.get("X-WP-Total")
    log(f"  truyencv: tổng {total}, {pages} trang")
    rows = {1: first.json()}
    with ThreadPoolExecutor(max_workers=2) as ex:
        futs = {ex.submit(fetch, p): p for p in range(2, pages + 1)}
        for fut in as_completed(futs):
            rows[futs[fut]] = fut.result().json()
    out = []
    for page in sorted(rows):
        for it in rows[page]:
            ms = str(it.get("manga_status") or "").lower()
            status = ("Hoàn Thành" if ms == "completed" else
                      "Đang Ra" if ms == "ongoing" else None)
            out.append({
                "source": "truyencv", "source_id": str(it["id"]),
                "id": it["id"], "slug": it.get("slug"),
                "title": clean_title(htmlmod.unescape(
                    (it.get("title") or {}).get("rendered", ""))),
                "author": "", "status": status, "chapters": None,
                "cover": "",
                "link": f"https://truyencv.io/truyen/{it.get('slug')}/",
                "modified": it.get("modified")})
    log(f"  truyencv catalog: {len(out)} truyện")
    return out


_ttv_clients = threading.local()


def _ttv_client():
    import tangthuvien as tt
    client = getattr(_ttv_clients, "client", None)
    if client is None:
        client = tt.Client()
        _ttv_clients.client = client
    return client


def scan_tangthuvien(deadline):
    """Extension vBook search: COMPLETED + UPDATING, 10/trang, không có
    số chương/tác giả trong catalog (detail/toc lúc xử lý)."""
    import tangthuvien as tt
    out = []
    for status, inp in (("Hoàn Thành", "/api/book?status=COMPLETED"),
                        ("Đang Ra", "/api/book?status=UPDATING")):
        tt.COMPLETED_INPUT = inp
        items, nxt = _ttv_client().catalog_page(1)
        # Ước lượng số trang: quét tuần tự theo data2 nhưng song song
        # theo lô trang dự đoán; dừng khi trang rỗng. Tổng đã biết xấp
        # xỉ từ lượt trước không lưu -> quét lô 40 trang/lần.
        all_items = list(items)
        page = 2
        while nxt:
            if deadline and time.time() > deadline:
                raise SourceError("tangthuvien scan vượt deadline")
            batch = list(range(page, page + 40))
            results = {}
            with ThreadPoolExecutor(max_workers=4) as ex:
                futs = {ex.submit(_ttv_client().catalog_page, p): p
                        for p in batch}
                for fut in as_completed(futs):
                    results[futs[fut]] = fut.result()
            stop = False
            for p in batch:
                page_items, page_nxt = results[p]
                if not page_items:
                    stop = True
                    break
                all_items.extend(page_items)
                if not page_nxt:
                    stop = True
                    break
            if stop:
                break
            page += 40
        seen = set()
        count = 0
        for it in all_items:
            link = (it.get("link") or "").strip()
            if not link or link in seen:
                continue
            seen.add(link)
            m = re.search(r"/book/([a-f0-9]+)", link)
            out.append({
                "source": "tangthuvien",
                "source_id": m.group(1) if m else link, "id": None,
                "slug": m.group(1) if m else link,
                "title": clean_title(it.get("name")), "author": "",
                "status": status, "chapters": None,
                "cover": it.get("cover") or "", "link": link,
                "modified": None})
            count += 1
        log(f"  tangthuvien {status}: {count} truyện")
    log(f"  tangthuvien catalog: {len(out)} truyện")
    return out


SCANNERS = {"mtc": scan_mtc, "apptruyenpro": scan_apptruyenpro,
            "truyencv": scan_truyencv, "tangthuvien": scan_tangthuvien}


def scan_catalogs(sources, deadline):
    """Quét song song các nguồn; nguồn lỗi bị loại khỏi lượt, ghi lỗi."""
    catalog, errors = {}, {}
    with ThreadPoolExecutor(max_workers=len(sources)) as ex:
        futs = {ex.submit(SCANNERS[s], deadline): s for s in sources}
        for fut in as_completed(futs):
            source = futs[fut]
            try:
                entries = fut.result()
                if len(entries) < MIN_CATALOG[source]:
                    raise SourceError(
                        f"catalog chỉ {len(entries)} < ngưỡng "
                        f"{MIN_CATALOG[source]}, nghi parse hỏng")
                catalog[source] = entries
            except Exception as e:
                errors[source] = str(e)[:300]
                log(f"NGUỒN LỖI {source}: {e} (bỏ qua nguồn này trong lượt)")
    return catalog, errors


# ---------------------------------------------------------------------------
# State: {version, updated_at, stories: {key: entry}, pending: [key]}
# entry: {title, folder, mode, source, source_id, slug, chapters_have
# (toc_total nguồn lúc xử lý gần nhất), downloaded, status, skipped
# {idx: iso}, banned, banned_sources[], gone, modified, last_checked,
# last_toc_check, extra_folders[]}
# ---------------------------------------------------------------------------
def load_state(bucket):
    raw = bucket.read_bytes(STATE_REL)
    if raw:
        try:
            state = json.loads(gzip.decompress(raw).decode("utf-8"))
            if isinstance(state, dict) and isinstance(
                    state.get("stories"), dict):
                log(f"state từ bucket: {len(state['stories'])} truyện, "
                    f"cập nhật {state.get('updated_at')}")
                return state, False
        except Exception as e:
            log(f"state hỏng ({e}), thử state-prev")
    raw = bucket.read_bytes(STATE_PREV_REL)
    if raw:
        try:
            state = json.loads(gzip.decompress(raw).decode("utf-8"))
            log(f"state từ bản backup prev: {len(state['stories'])} truyện")
            return state, False
        except Exception:
            pass
    return {"version": 1, "updated_at": None, "stories": {},
            "pending": []}, True


def save_state(bucket, state):
    state["updated_at"] = now_iso()
    payload = gzip.compress(
        json.dumps(state, ensure_ascii=False,
                   separators=(",", ":")).encode("utf-8"), compresslevel=6)
    # Backup bản hiện tại trước khi ghi đè (bucket không rename atomic).
    try:
        old_hash = bucket.xet_hash_of(STATE_REL)
        if old_hash:
            bucket.copy_files([(old_hash, STATE_PREV_REL)])
    except Exception as e:
        log(f"backup state-prev lỗi (vẫn ghi state mới): {e}")
    bucket.write_bytes_now(STATE_REL, payload)
    log(f"đã ghi state {len(payload) / 1e6:.2f}MB gz, "
        f"{len(state['stories'])} truyện")


def bootstrap_from_progress(bucket, folders_by_mode):
    """Lần đầu: dựng state từ listing folder + progress cũ của fleet
    Tàng Thư Viện / 3 kho. Folder là sự thật về tồn tại/mode; progress
    cho source/source_id/số chương. Truyện progress có skipped_locked
    mà folder không còn (đã bị xoá theo quy tắc VIP) -> banned."""
    folder_mode = {}
    for mode, folders in folders_by_mode.items():
        for folder in folders:
            folder_mode.setdefault(folder, []).append(mode)
    progress_rels = []
    for prefix in ("_catalog_3kho", "_catalog_tangthuvien",
                   "_catalog_tangthuvien_dangra"):
        try:
            for e in bucket.list_prefix(prefix + "/", recursive=True):
                p = getattr(e, "path", "")
                if "progress" in p and p.endswith(".json"):
                    progress_rels.append(p)
        except Exception as e:
            log(f"list progress {prefix} lỗi: {e}")
    log(f"bootstrap: {len(progress_rels)} file progress cũ")
    progress = bucket.read_many_json(sorted(progress_rels))
    stories = {}
    banned_seed = 0
    for rel, obj in progress.items():
        recs = (obj or {}).get("stories") or {}
        for rec_key, rec in recs.items():
            if not isinstance(rec, dict) or not rec.get("title"):
                continue
            key = norm_key(rec["title"])
            if not key:
                continue
            folder = rec.get("folder") or safe_name(rec["title"])
            source = rec.get("source")
            if not source:
                source = "tangthuvien"
            source_id = rec.get("id") or rec.get("slug") or rec_key
            modes = folder_mode.get(folder) or []
            locked = rec.get("skipped_locked") or []
            # Mode của record progress: prefix 3kho hoặc thư mục catalog
            # TTV. Record của phiên bản khác mode với folder thật thì
            # bỏ qua (tránh gán số chương/source_id của bản đã bị xoá
            # cho folder bản còn lại, vd Vạn Tộc Chi Kiếp).
            rec_mode = None
            if rec.get("prefix"):
                rec_mode = rec["prefix"].split("/")[-1]
            elif "_catalog_tangthuvien_dangra" in rel:
                rec_mode = "DangRa"
            elif "_catalog_tangthuvien" in rel:
                rec_mode = "DaXong"
            if modes and rec_mode and rec_mode not in modes:
                continue
            if not modes:
                # Folder không còn: nếu từng có chương khoá -> đã bị xoá
                # theo quy tắc VIP, banned để không tải lại.
                if locked and key not in stories:
                    stories[key] = {
                        "title": clean_title(rec["title"]), "folder": None,
                        "mode": None, "source": source,
                        "source_id": str(source_id),
                        "slug": rec.get("slug"), "chapters_have": None,
                        "downloaded": 0, "status": None, "skipped": {},
                        "banned": True,
                        "banned_sources": [source],
                        "banned_reason": "seed: progress cũ có "
                                         "skipped_locked, folder đã bị xoá",
                        "gone": False, "modified": None,
                        "last_checked": None, "last_toc_check": None,
                        "extra_folders": []}
                    banned_seed += 1
                continue
            mode = modes[0]
            toc_total = rec.get("toc_total")
            chapters_have = toc_total if toc_total else (
                (rec.get("chapters") or 0) + len(locked)
                + len(rec.get("skipped_empty") or rec.get("skipped")
                      or [])) or None
            skipped = {str(i): rec.get("updated_at") or now_iso()
                       for i in (rec.get("skipped_empty")
                                 or rec.get("skipped") or [])}
            entry = {
                "title": clean_title(rec["title"]), "folder": folder,
                "mode": mode, "source": source,
                "source_id": str(source_id), "slug": rec.get("slug"),
                "chapters_have": chapters_have,
                "downloaded": rec.get("chapters"),
                "status": STATUS_OF_MODE[mode], "skipped": skipped,
                "banned": False, "banned_sources": [], "gone": False,
                "modified": None, "last_checked": None,
                "last_toc_check": rec.get("updated_at"),
                "extra_folders": []}
            old = stories.get(key)
            if old is None or (old.get("banned") and not entry["banned"]):
                stories[key] = entry
            elif (entry.get("downloaded") or 0) > (
                    old.get("downloaded") or 0):
                entry["extra_folders"] = old.get("extra_folders") or []
                stories[key] = entry
    # Folder chưa có trong progress -> entry chưa biết source/số chương,
    # bổ sung dần bằng info.json ở các lượt sau.
    known_folders = {(e["mode"], e["folder"]) for e in stories.values()
                     if e.get("folder")}
    added = 0
    for mode, folders in folders_by_mode.items():
        for folder in folders:
            if (mode, folder) in known_folders:
                continue
            key = norm_key(folder)
            if not key:
                continue
            old = stories.get(key)
            if old and old.get("folder"):
                extra = {"mode": mode, "folder": folder}
                if extra not in (old.get("extra_folders") or []):
                    old.setdefault("extra_folders", []).append(extra)
                continue
            if old and old.get("banned"):
                # Folder tồn tại thật thì không banned (progress seed sai
                # do trùng tên): khôi phục thành entry thường.
                old.update(folder=folder, mode=mode, banned=False,
                           status=STATUS_OF_MODE[mode])
                continue
            stories[key] = {
                "title": folder, "folder": folder, "mode": mode,
                "source": None, "source_id": None, "slug": None,
                "chapters_have": None, "downloaded": None,
                "status": STATUS_OF_MODE[mode], "skipped": {},
                "banned": False, "banned_sources": [], "gone": False,
                "modified": None, "last_checked": None,
                "last_toc_check": None, "extra_folders": []}
            added += 1
    log(f"bootstrap state: {len(stories)} key "
        f"({banned_seed} banned seed VIP, {added} folder chưa rõ nguồn)")
    return {"version": 1, "updated_at": None, "stories": stories,
            "pending": []}


def reconcile_folders(state, folders_by_mode, report):
    """Đối chiếu state với listing folder thật mỗi lượt: folder mới ->
    thêm entry; folder biến mất -> gone (không tự tải lại, tránh khôi
    phục truyện Young đã xoá tay); mode đổi -> cập nhật mode."""
    stories = state["stories"]
    # Đối chiếu theo TÊN FOLDER chính xác (folder trùng tên có hậu tố
    # id ngắn, norm_key(folder) khác key truyện).
    present_by_folder = {}
    present_by_key = {}
    for mode, folders in folders_by_mode.items():
        for folder in folders:
            present_by_folder.setdefault(folder, []).append(mode)
            present_by_key.setdefault(norm_key(folder), []).append(
                (mode, folder))
    for key, entry in stories.items():
        if entry.get("banned") or not entry.get("folder"):
            continue
        places = present_by_key.get(key) or []
        mine = [(m, entry["folder"]) for m in
                present_by_folder.get(entry["folder"]) or []]
        if not mine:
            if not entry.get("gone"):
                entry["gone"] = True
                report["gone"].append(
                    {"key": key, "title": entry.get("title"),
                     "folder": entry.get("folder"),
                     "mode": entry.get("mode")})
                log(f"GONE folder biến mất: {entry.get('mode')}/"
                    f"{entry.get('folder')} (đánh dấu gone, không tải lại)")
            continue
        entry["gone"] = False
        mode = mine[0][0]
        if mode != entry.get("mode"):
            log(f"mode đổi tay: {entry['folder']} {entry.get('mode')} "
                f"-> {mode}")
            entry["mode"] = mode
            entry["status"] = STATUS_OF_MODE[mode]
        extras = [{"mode": m, "folder": f} for m, f in places
                  if f != entry["folder"]]
        entry["extra_folders"] = extras
    known = {(e["mode"], e["folder"]) for e in stories.values()
             if e.get("folder")}
    for mode, folders in folders_by_mode.items():
        for folder in folders:
            if (mode, folder) in known:
                continue
            key = norm_key(folder)
            if not key or key in stories:
                continue
            stories[key] = {
                "title": folder, "folder": folder, "mode": mode,
                "source": None, "source_id": None, "slug": None,
                "chapters_have": None, "downloaded": None,
                "status": STATUS_OF_MODE[mode], "skipped": {},
                "banned": False, "banned_sources": [], "gone": False,
                "modified": None, "last_checked": None,
                "last_toc_check": None, "extra_folders": []}
            report["folders_adopted"].append(
                {"key": key, "mode": mode, "folder": folder})
    dup_keys = [k for k, e in stories.items() if e.get("extra_folders")]
    report["duplicate_keys"] = len(dup_keys)
    if dup_keys:
        log(f"cảnh báo: {len(dup_keys)} key có folder trùng "
            f"(chỉ cập nhật folder chính, không xoá trùng)")


def resolve_unknown_chapters(bucket, state, catalog_by_key, cap, report):
    """Đọc info.json theo lô cho truyện DangRa chưa biết chapters_have
    mà catalog có ứng viên, để biết có chương mới hay không. Dần dần
    qua các lượt, không đọc 36k info mỗi lượt."""
    stories = state["stories"]
    todo = []
    for key, entry in stories.items():
        if len(todo) >= cap:
            break
        if (entry.get("mode") == "DangRa" and not entry.get("banned")
                and not entry.get("gone")
                and entry.get("chapters_have") is None
                and key in catalog_by_key):
            todo.append(key)
    if not todo:
        return
    rels = [f"KhoTruyen/{stories[k]['mode']}/{stories[k]['folder']}"
            f"/info.json" for k in todo]
    infos = bucket.read_many_json(rels)
    resolved = 0
    for key, rel in zip(todo, rels):
        info = infos.get(rel)
        if not info:
            continue
        total = info.get("total_chapters")
        labels = info.get("chapters") or []
        stories[key]["chapters_have"] = (
            total if isinstance(total, int) and total >= len(labels)
            else len(labels)) or None
        stories[key]["downloaded"] = len(labels)
        if info.get("title"):
            stories[key]["title"] = clean_title(info["title"])
        resolved += 1
    report["info_resolved"] = resolved
    log(f"đọc info.json bổ sung chapters_have: {resolved}/{len(todo)}")


# ---------------------------------------------------------------------------
# Chọn ứng viên + hàng đợi xử lý
# ---------------------------------------------------------------------------
def group_catalog(catalog):
    """key -> [entry...] giữ MỌI phiên bản cùng tên (một nguồn có thể
    có bản dịch hoàn thành + bản đang ra khác source_id), sắp xếp ưu
    tiên nguồn dịch trước, nhiều chương trước."""
    by_key = defaultdict(list)
    for source, entries in catalog.items():
        for e in entries:
            key = norm_key(e["title"])
            if key:
                by_key[key].append(e)
    return {key: sorted(cands,
                         key=lambda e: (SOURCE_PRIORITY[e["source"]],
                                        -(e.get("chapters") or 0)))
            for key, cands in by_key.items()}


def pick_candidate(entry, candidates):
    """Truyện đã có: giữ nguồn cũ nếu còn trong catalog (tránh lệch
    đánh số), trừ nguồn đã banned. Truyện mới: ứng viên ưu tiên nhất
    chưa bị banned theo key+source."""
    banned_sources = set((entry or {}).get("banned_sources") or [])
    usable = [c for c in candidates if c["source"] not in banned_sources]
    if not usable:
        return None
    if entry and entry.get("source"):
        # Đúng phiên bản đã tải (source + source_id) trước tiên: cùng
        # tên có thể có bản dịch hoàn thành và bản đang ra khác nhau,
        # không lấy trạng thái/số chương của phiên bản khác.
        for c in usable:
            if c["source"] == entry["source"] and str(
                    c.get("source_id")) == str(entry.get("source_id")):
                return c
        for c in usable:
            if c["source"] == entry["source"]:
                return c
    return usable[0]


def candidate_status(candidates, chosen):
    """Chỉ trạng thái của phiên bản đã chọn; phiên bản khác cùng tên
    hoàn thành không làm truyện đang ra bị chuyển DaXong."""
    return chosen.get("status") if chosen else None


def candidate_chapters(candidates, chosen, have=None):
    """Số chương của ứng viên đã chọn. Chỉ mượn số của AppTruyenPro
    khi nguồn chọn là Tàng Thư Viện (cùng backend, cùng đánh số);
    KHÔNG mượn số MTC/TCV vì bản convert/khác nguồn lệch số chương
    rất lớn so với bản dịch đã tải."""
    if chosen and chosen.get("chapters") is not None:
        return chosen["chapters"]
    if chosen and chosen["source"] == "tangthuvien":
        atp = [c["chapters"] for c in candidates
               if c["source"] == "apptruyenpro"
               and c.get("chapters") is not None]
        if atp:
            # Nhiều phiên bản ATP cùng tên: lấy số gần chapters_have
            # nhất (đúng phiên bản đã tải), chưa biết thì lấy lớn nhất.
            return (min(atp, key=lambda n: abs(n - have))
                    if have is not None else max(atp))
    return None


def build_queue(state, catalog_by_key, scanned_sources, report):
    """Trả list task {key, kind, candidates, chosen, delta, status}.
    kind: new | update | transition | toc_check. Ưu tiên: pending lượt
    trước, chuyển trạng thái, DangRa có chương mới, truyện mới,
    DaXong có chương mới, kiểm tra toc xoay vòng."""
    stories = state["stories"]
    pending_keys = [k for k in state.get("pending") or []
                    if k in catalog_by_key]
    pending_set = set(pending_keys)
    tasks = []
    stats = Counter()
    for key, candidates in catalog_by_key.items():
        entry = stories.get(key)
        if entry and (entry.get("banned") or entry.get("gone")):
            stats["banned_or_gone"] += 1
            continue
        chosen = pick_candidate(entry, candidates)
        if chosen is None:
            stats["all_sources_banned"] += 1
            continue
        status = candidate_status(candidates, chosen)
        chapters = candidate_chapters(
            candidates, chosen,
            entry.get("chapters_have") if entry else None)
        if entry is None or not entry.get("folder"):
            tasks.append({"key": key, "kind": "new",
                          "candidates": candidates, "chosen": chosen,
                          "delta": chapters, "status": status,
                          "pending": key in pending_set})
            stats["new"] += 1
            continue
        mode = entry.get("mode")
        have = entry.get("chapters_have")
        # Baseline số chương catalog: PROCESS của MTC là số thứ tự
        # chương mới nhất, lệch hệ thống so với toc count (cả hai
        # chiều), nên chỉ so catalog với baseline catalog lần trước.
        # Lần đầu chưa có baseline: nguồn dịch (ATP/TTV) so với
        # chapters_have đáng tin; MTC chỉ queue khi chênh lệch rất
        # lớn (nghi partial thật), còn lại seed baseline = catalog.
        baseline = entry.get("catalog_baseline")
        if baseline is not None and chapters is not None:
            delta = chapters - baseline
        elif chapters is not None and have is not None:
            raw_delta = chapters - have
            if chosen["source"] == "mtc" and raw_delta <= max(
                    50, have * 0.2):
                entry["catalog_baseline"] = chapters
                stats["baseline_seeded"] += 1
                delta = 0
            else:
                delta = raw_delta
        else:
            delta = None
        modified_changed = (
            chosen.get("modified") and entry.get("modified")
            and chosen["modified"] != entry["modified"])
        # Lần đầu thấy modified (bootstrap) chưa biết baseline: nếu
        # chapters_have đã biết từ progress thì không coi là thay đổi.
        if chosen.get("modified") and not entry.get("modified") \
                and have is None:
            modified_changed = True
        transition = (status is not None
                      and MODE_OF_STATUS[status] != mode)
        if transition:
            tasks.append({"key": key, "kind": "transition",
                          "candidates": candidates, "chosen": chosen,
                          "delta": delta, "status": status,
                          "pending": key in pending_set})
            stats["transition"] += 1
        elif delta is not None and delta > 0:
            tasks.append({"key": key, "kind": "update",
                          "candidates": candidates, "chosen": chosen,
                          "delta": delta, "status": status,
                          "pending": key in pending_set})
            stats[f"update_{mode}"] += 1
        elif modified_changed:
            tasks.append({"key": key, "kind": "update",
                          "candidates": candidates, "chosen": chosen,
                          "delta": None, "status": status,
                          "pending": key in pending_set})
            stats[f"update_{mode}_modified"] += 1
        elif chapters is None and mode == "DangRa":
            # Không tín hiệu số chương (TTV-only): kiểm tra toc xoay
            # vòng theo last_toc_check cũ nhất, giới hạn ở bước chạy.
            tasks.append({"key": key, "kind": "toc_check",
                          "candidates": candidates, "chosen": chosen,
                          "delta": None, "status": status,
                          "pending": key in pending_set})
            stats["toc_check_pool"] += 1
        else:
            stats["up_to_date"] += 1
            entry["last_checked"] = now_iso()
            if chapters is not None:
                entry["catalog_baseline"] = chapters
            if chosen.get("modified"):
                entry["modified"] = chosen["modified"]
    report["queue_stats"] = dict(stats)
    samples = {}
    for task in tasks:
        bucket_samples = samples.setdefault(task["kind"], [])
        if len(bucket_samples) < 100:
            e = stories.get(task["key"]) or {}
            bucket_samples.append({
                "key": task["key"], "title": task["chosen"]["title"],
                "source": task["chosen"]["source"],
                "catalog_chapters": candidate_chapters(
                    task["candidates"], task["chosen"],
                    e.get("chapters_have")),
                "chapters_have": e.get("chapters_have"),
                "delta": task["delta"], "status": task["status"],
                "mode": e.get("mode"),
                "sources": [c["source"] for c in task["candidates"]]})
    report["queue_samples"] = samples

    def sort_key(task):
        entry = stories.get(task["key"]) or {}
        kind_rank = {"transition": 0, "update": 1, "new": 2,
                     "toc_check": 3}[task["kind"]]
        if task["kind"] == "update" and entry.get("mode") == "DaXong":
            kind_rank = 2
        if task["kind"] == "new":
            kind_rank = 2
        return (kind_rank, 0 if task["pending"] else 1,
                -(task["delta"] or 0) if task["kind"] in
                ("transition", "update") else (task["delta"] or 10 ** 9),
                entry.get("last_toc_check") or "")
    tasks.sort(key=sort_key)
    return tasks


# ---------------------------------------------------------------------------
# Adapter thống nhất detail/toc/chap cho 4 nguồn
# toc item: {label, locked, ref}; detail: {title, author, description,
# cover_url}
# ---------------------------------------------------------------------------
_dk_client = threading.local()


def dk_client():
    import download3kho as dk
    client = getattr(_dk_client, "client", None)
    if client is None:
        client = dk.Client()
        _dk_client.client = client
    return client


def fetch_detail_toc(cand, deadline):
    source = cand["source"]
    if source == "tangthuvien":
        import tangthuvien as tt
        client = _ttv_client()
        detail = toc = None
        last = None
        for attempt in range(3):
            try:
                detail = client.detail(cand["link"]) or {}
                toc = client.toc(cand["link"]) or []
                if detail and toc:
                    break
                last = SourceError("extension detail/toc trống")
            except tt.StopRun as e:
                last = e
                tt._wait_circuit()
            except Exception as e:
                last = e
                time.sleep(3 * (attempt + 1))
        if not detail or not toc:
            raise SourceError(f"tangthuvien detail/toc fail: {last}")
        items = [{"label": (c.get("name") or f"Chương {i}").strip(),
                  "locked": False,
                  "ref": c.get("url") or c.get("link")}
                 for i, c in enumerate(toc, 1)
                 if c.get("url") or c.get("link")]
        return ({"title": clean_title(detail.get("name"))
                 or cand["title"],
                 "author": (detail.get("author") or "").strip(),
                 "description": clean_text(detail.get("description")
                                           or ""),
                 "cover_url": detail.get("cover") or cand.get("cover")
                 or ""}, items)
    book = {"source": source, "id": cand.get("id"),
            "slug": cand.get("slug"), "title": cand["title"],
            "author": cand.get("author") or "",
            "status": cand.get("status") or "Đang Ra",
            "cover": cand.get("cover") or ""}
    detail, toc = dk_client().detail_toc(book, deadline)
    detail = {"title": clean_title(detail.get("title")) or cand["title"],
              "author": (detail.get("author") or "").strip(),
              "description": detail.get("description") or "",
              "cover_url": detail.get("cover_url") or cand.get("cover")
              or "", "_book": book, "_raw": detail}
    items = [{"label": c["label"], "locked": bool(c.get("locked")),
              "ref": c.get("ref")} for c in toc]
    return detail, items


def fetch_chapter(cand, detail, item, deadline):
    """Trả text thuần; raise LockedStory / EmptyChapter / Exception."""
    source = cand["source"]
    if source == "tangthuvien":
        import tangthuvien as tt
        from vbook_engine import ExtensionError
        raw = None
        last = None
        for attempt in range(4):
            try:
                raw = _ttv_client().chap(item["ref"])
                last = None
                break
            except tt.StopRun as e:
                last = e
                tt._wait_circuit()
                if deadline and time.time() > deadline:
                    raise SourceError("deadline khi chờ circuit TTV")
            except ExtensionError as e:
                msg = str(e).lower()
                if any(w in msg for w in LOCK_WORDS):
                    raise LockedStory(str(e)[:200])
                if "trống" in msg or "không tải được chương" in msg:
                    raise EmptyChapter(str(e)[:200])
                last = e
                time.sleep(5 * (attempt + 1) + random.uniform(0, 3))
        if last is not None:
            raise SourceError(f"tangthuvien chap fail: {last}")
        text = clean_text(raw)
    else:
        import download3kho as dk
        try:
            text = dk_client().chap(detail["_book"], detail["_raw"],
                                    item, deadline)
        except dk.LockedChapter as e:
            raise LockedStory(str(e)[:200])
        text = clean_text(text)
    lines = text.split("\n")
    if lines and item["label"] and lines[0].strip() == item["label"]:
        text = "\n".join(lines[1:]).strip()
    if len(text) < 30:
        if any(w in text.lower() for w in LOCK_WORDS):
            raise LockedStory(f"nội dung ngắn có dấu hiệu khoá: "
                              f"{text[:80]!r}")
        raise EmptyChapter(f"nội dung {len(text)} ký tự")
    return text


def fetch_cover_png(cand, cover_url):
    if not cover_url or "poster//" in cover_url:
        return None
    cands = [cover_url,
             cover_url.replace("cdn.apptruyen.net", "cdn.truyenonl.net"),
             cover_url.replace("cdn.truyenonl.net", "cdn.apptruyen.net")]
    for url in dict.fromkeys(cands):
        try:
            r = requests.get(url, headers={"User-Agent": UA}, timeout=40)
            if r.status_code == 200 and len(r.content) > 1000:
                png = to_png(r.content)
                if png:
                    return png
        except Exception as e:
            log(f"  cover lỗi {url[:80]}: {e}")
    return None


# ---------------------------------------------------------------------------
# Xoá / chuyển folder truyện (verify đếm file trước/sau, guard path)
# ---------------------------------------------------------------------------
def _guard_story_path(mode, folder):
    if mode not in MODES or not folder or "/" in folder \
            or folder in (".", ".."):
        raise SourceError(f"path truyện không hợp lệ: {mode}/{folder}")


def delete_story_folder(bucket, mode, folder):
    _guard_story_path(mode, folder)
    files = bucket.list_story_files(mode, folder)
    paths = [e.path for e in files]
    log(f"  XOÁ folder {mode}/{folder}: {len(paths)} file")
    if paths:
        bucket.delete_files(paths)
    remaining = bucket.list_story_files(mode, folder)
    if remaining:
        raise SourceError(f"xoá chưa hết {mode}/{folder}: còn "
                          f"{len(remaining)} file")
    return len(paths)


def move_story_folder(bucket, folder, from_mode, to_mode):
    _guard_story_path(from_mode, folder)
    _guard_story_path(to_mode, folder)
    if from_mode == to_mode:
        return 0
    files = bucket.list_story_files(from_mode, folder)
    if not files:
        raise SourceError(f"move: folder nguồn rỗng {from_mode}/{folder}")
    existing_dest = bucket.list_story_files(to_mode, folder)
    if existing_dest:
        raise SourceError(f"move: đích đã có {len(existing_dest)} file "
                          f"{to_mode}/{folder}, không ghi đè")
    copies = []
    for e in files:
        name = e.path.split("/", 3)[3]
        xet = getattr(e, "xet_hash", None) or getattr(e, "xetHash", None)
        if not xet:
            raise SourceError(f"move: file thiếu xet_hash {e.path}")
        copies.append((xet, f"KhoTruyen/{to_mode}/{folder}/{name}"))
    log(f"  CHUYỂN {from_mode} -> {to_mode}/{folder}: {len(copies)} file")
    bucket.copy_files(copies)
    dest = bucket.list_story_files(to_mode, folder)
    if len(dest) != len(files):
        raise SourceError(f"move verify fail: nguồn {len(files)} file, "
                          f"đích {len(dest)} file (chưa xoá nguồn)")
    bucket.delete_files([e.path for e in files])
    remaining = bucket.list_story_files(from_mode, folder)
    if remaining:
        raise SourceError(f"move: nguồn còn {len(remaining)} file sau xoá")
    return len(files)


# ---------------------------------------------------------------------------
# Xử lý 1 truyện: tải mới / tải bù / chuyển mode / xoá VIP
# ---------------------------------------------------------------------------
CHAPTER_THREADS = {"mtc": 6, "apptruyenpro": 2, "truyencv": 1,
                   "tangthuvien": 4}


def _set_baseline(entry, task, cand):
    chapters = candidate_chapters(task["candidates"], cand,
                                  entry.get("chapters_have"))
    if chapters is not None:
        entry["catalog_baseline"] = chapters


def process_task(bucket, state, task, budget, deadline, report,
                 dry_run=False):
    """budget: dict {stories_left, chapters_left} sửa tại chỗ.
    Trả 'done' | 'deferred' (hết ngân sách, để lượt sau)."""
    key = task["key"]
    entry = state["stories"].get(key)
    is_new = entry is None or not entry.get("folder")
    candidates = list(task["candidates"])
    # Thứ tự thử nguồn: ứng viên đã chọn trước; truyện mới thử tiếp các
    # nguồn khác nếu nguồn trước bị khoá; truyện đã có chỉ dùng nguồn
    # đã chọn (khoá -> xoá + banned theo quy tắc Young).
    chosen = task["chosen"]
    try_order = [chosen] + ([c for c in candidates if c is not chosen]
                            if is_new else [])
    last_error = None
    for cand in try_order:
        try:
            return _process_with_candidate(
                bucket, state, task, entry, cand, budget, deadline,
                report, dry_run)
        except LockedStory as e:
            last_error = e
            log(f"  KHOÁ/VIP [{cand['source']}] {cand['title']}: {e}")
            if is_new:
                # Xoá folder tải dở của nguồn bị khoá trước khi thử
                # nguồn khác / banned, không giữ bản thiếu.
                cur = state["stories"].get(key) or {}
                if cur.get("folder") and cur.get("mode") \
                        and not dry_run:
                    bucket.flush()
                    delete_story_folder(bucket, cur["mode"],
                                        cur["folder"])
                cur.update(folder=None, mode=None, downloaded=0)
                _ban_source(state, key, cand, str(e), report)
                entry = state["stories"].get(key)
                continue
            _delete_and_ban(bucket, state, key, entry, cand, str(e),
                            report, dry_run)
            return "done"
    # Mọi nguồn ứng viên đều khoá (truyện mới): banned key.
    if is_new and last_error is not None:
        entry = state["stories"].setdefault(key, _blank_entry(
            task["candidates"][0]["title"]))
        entry.update(banned=True, folder=None, mode=None,
                     banned_reason=f"mọi nguồn đều có chương khoá: "
                                   f"{last_error}")
        report["banned"].append({"key": key, "title": entry["title"],
                                 "reason": entry["banned_reason"]})
        return "done"
    return "done"


def _blank_entry(title):
    return {"title": clean_title(title), "folder": None, "mode": None,
            "source": None, "source_id": None, "slug": None,
            "chapters_have": None, "downloaded": 0, "status": None,
            "skipped": {}, "banned": False, "banned_sources": [],
            "gone": False, "modified": None, "last_checked": None,
            "last_toc_check": None, "extra_folders": []}


def _ban_source(state, key, cand, reason, report):
    entry = state["stories"].setdefault(key, _blank_entry(cand["title"]))
    if cand["source"] not in entry["banned_sources"]:
        entry["banned_sources"].append(cand["source"])
    report["source_banned"].append(
        {"key": key, "title": cand["title"], "source": cand["source"],
         "reason": reason[:200]})


def _delete_and_ban(bucket, state, key, entry, cand, reason, report,
                    dry_run):
    folder, mode = entry.get("folder"), entry.get("mode")
    deleted = 0
    if folder and mode and not dry_run:
        bucket.flush()
        deleted = delete_story_folder(bucket, mode, folder)
    entry.update(banned=True, folder=None, mode=None, downloaded=0,
                 banned_reason=f"chương khoá/VIP ở {cand['source']}: "
                               f"{reason}"[:300])
    if cand["source"] not in entry["banned_sources"]:
        entry["banned_sources"].append(cand["source"])
    report["deleted_vip"].append(
        {"key": key, "title": entry.get("title"), "folder": folder,
         "mode": mode, "files_deleted": deleted,
         "source": cand["source"], "reason": reason[:200],
         "dry_run": dry_run})
    log(f"  ĐÃ XOÁ + BANNED {entry.get('title')} ({deleted} file)")


def _process_with_candidate(bucket, state, task, entry, cand, budget,
                            deadline, report, dry_run):
    key = task["key"]
    is_new = entry is None or not entry.get("folder")
    status = task["status"] or cand.get("status") or (
        STATUS_OF_MODE[entry["mode"]] if entry and entry.get("mode")
        else "Đang Ra")
    target_mode = MODE_OF_STATUS[status]
    detail, toc = fetch_detail_toc(cand, deadline)
    locked_idx = [i for i, c in enumerate(toc, 1) if c["locked"]]
    if locked_idx:
        raise LockedStory(f"toc có {len(locked_idx)} chương khoá "
                          f"(đầu tiên #{locked_idx[0]})")
    if entry is not None:
        entry["last_toc_check"] = now_iso()
    if is_new:
        folder = safe_name(detail["title"])
        mode = target_mode
        existing_idx, existing_labels = set(), {}
        # Folder trùng tên đã tồn tại ở mode nào đó mà key không khớp
        # (biến thể tên): không ghi đè, báo cáo và bỏ qua.
        for m in MODES:
            if bucket.list_story_files(m, folder):
                report["collisions"].append(
                    {"key": key, "title": detail["title"], "mode": m,
                     "folder": folder})
                log(f"  COLLISION folder đã có {m}/{folder}, bỏ qua "
                    f"(không ghi đè)")
                return "done"
    else:
        folder, mode = entry["folder"], entry["mode"]
        files = bucket.list_story_files(mode, folder)
        existing_idx = set()
        for e in files:
            m = re.match(r"(\d+) - .*\.txt$", e.path.split("/")[-1])
            if m:
                existing_idx.add(int(m.group(1)))
        info = bucket.read_json(f"KhoTruyen/{mode}/{folder}/info.json") \
            or {}
        labels = info.get("chapters") or []
        existing_labels = {}
        if len(labels) == len(existing_idx):
            existing_labels = dict(zip(sorted(existing_idx), labels))
        detail = {
            "title": entry.get("title") or detail["title"],
            "author": info.get("author") or detail["author"],
            "description": info.get("description")
            or detail["description"],
            "cover_url": detail["cover_url"],
            "_book": detail.get("_book"), "_raw": detail.get("_raw")}
    skipped = dict((entry or {}).get("skipped") or {})
    retry_before = (datetime.now(timezone.utc)
                    - timedelta(days=30)).isoformat()
    todo_idx = []
    for idx, item in enumerate(toc, 1):
        if idx in existing_idx:
            continue
        if str(idx) in skipped and skipped[str(idx)] > retry_before:
            continue
        todo_idx.append(idx)
    # toc_check không có chương mới: chỉ cập nhật baseline rồi thôi.
    if task["kind"] == "toc_check" and not todo_idx:
        if entry is not None:
            entry["chapters_have"] = len(toc)
            _set_baseline(entry, task, cand)
            entry["last_checked"] = now_iso()
            if cand.get("modified"):
                entry["modified"] = cand["modified"]
        return "done"
    # Ngân sách chương: truyện đầu tiên của lượt được phép vượt để
    # không kẹt vĩnh viễn vì 1 truyện quá dài; còn lại defer.
    if todo_idx and len(todo_idx) > budget["chapters_left"] \
            and budget["stories_done"] > 0:
        log(f"  DEFER {detail['title']}: cần {len(todo_idx)} chương, "
            f"ngân sách còn {budget['chapters_left']}")
        return "deferred"
    if dry_run:
        log(f"  [dry-run] {task['kind']} [{cand['source']}] "
            f"{detail['title']}: toc {len(toc)}, tải {len(todo_idx)} "
            f"chương -> {target_mode}/{folder}")
        report["dry_run_plan"].append(
            {"key": key, "kind": task["kind"], "source": cand["source"],
             "title": detail["title"], "toc": len(toc),
             "to_download": len(todo_idx), "target_mode": target_mode,
             "folder": folder})
        budget["chapters_left"] -= len(todo_idx)
        budget["stories_done"] += 1
        return "done"

    log(f"== {task['kind']} [{cand['source']}] {detail['title']} -> "
        f"{mode}/{folder} (toc {len(toc)}, đã có {len(existing_idx)}, "
        f"tải {len(todo_idx)})")
    prefix = f"KhoTruyen/{mode}/{folder}"
    has_cover = any(e.path.endswith("/cover.png")
                    for e in bucket.list_story_files(mode, folder)) \
        if not is_new else False
    if not has_cover:
        png = fetch_cover_png(cand, detail["cover_url"])
        if png:
            bucket.stage(f"{prefix}/cover.png", png)
        else:
            log("  cover MISSING (vẫn ghi info+chương)")
    if is_new:
        # info.json mốc resume ngay từ đầu, bản chuẩn ghi cuối truyện.
        bucket.stage(f"{prefix}/info.json", json.dumps({
            "title": detail["title"], "author": detail["author"],
            "description": detail["description"], "status": status,
            "cover": "cover.png", "total_chapters": 0, "chapters": []},
            ensure_ascii=False, indent=2))
        entry = state["stories"].setdefault(key, _blank_entry(
            detail["title"]))
        entry.update(folder=folder, mode=mode, title=detail["title"],
                     source=cand["source"],
                     source_id=cand["source_id"], slug=cand.get("slug"),
                     status=status, gone=False)
        bucket.flush()

    labels_by_idx = dict(existing_labels)
    for idx in existing_idx:
        if idx not in labels_by_idx and idx <= len(toc):
            labels_by_idx[idx] = toc[idx - 1]["label"]
    new_chapters, failed = 0, []
    locked_error = None
    threads = CHAPTER_THREADS.get(cand["source"], 2)

    def download_one(idx):
        item = toc[idx - 1]
        text = fetch_chapter(cand, detail, item, deadline)
        bucket.stage(f"{prefix}/{chapter_filename(idx, item['label'])}",
                     text)
        return idx, item["label"]

    pending = list(todo_idx)
    while pending and locked_error is None:
        if deadline and time.time() > deadline:
            log("  hết ngân sách thời gian giữa truyện, lưu phần đã tải")
            break
        batch, pending = pending[:threads * 20], pending[threads * 20:]
        with ThreadPoolExecutor(max_workers=threads) as ex:
            futs = {ex.submit(download_one, idx): idx for idx in batch}
            for fut in as_completed(futs):
                idx = futs[fut]
                try:
                    _, label = fut.result()
                    labels_by_idx[idx] = label
                    skipped.pop(str(idx), None)
                    new_chapters += 1
                except LockedStory as e:
                    locked_error = e
                except EmptyChapter as e:
                    skipped[str(idx)] = now_iso()
                    log(f"  ch {idx} trống/placeholder, skipped: {e}")
                except Exception as e:
                    failed.append({"number": idx,
                                   "error": str(e)[:200]})
                    log(f"  ch {idx} FAILED: {e}")
    bucket.flush()
    if locked_error is not None:
        raise locked_error
    labels = [labels_by_idx[i] for i in sorted(labels_by_idx)]
    bucket.stage(f"{prefix}/info.json", json.dumps({
        "title": detail["title"], "author": detail["author"],
        "description": detail["description"], "status": status,
        "cover": "cover.png", "total_chapters": len(labels),
        "chapters": labels}, ensure_ascii=False, indent=2))
    bucket.flush()
    budget["chapters_left"] -= new_chapters
    budget["stories_done"] += 1

    entry.update(title=detail["title"], folder=folder, mode=mode,
                 source=cand["source"], source_id=cand["source_id"],
                 slug=cand.get("slug"), chapters_have=len(toc),
                 downloaded=len(labels), status=status,
                 skipped=skipped, last_checked=now_iso(),
                 last_toc_check=now_iso())
    if cand.get("modified"):
        entry["modified"] = cand["modified"]
    _set_baseline(entry, task, cand)
    record = {"key": key, "title": detail["title"],
              "source": cand["source"], "folder": folder, "mode": mode,
              "toc": len(toc), "new_chapters": new_chapters,
              "downloaded": len(labels), "skipped": len(skipped),
              "failed": failed[:10]}
    if is_new:
        report["new_stories"].append(record)
    elif new_chapters or failed:
        report["updated_stories"].append(record)
    if failed:
        report["errors"].append(
            {"key": key, "title": detail["title"],
             "error": f"{len(failed)} chương lỗi: {failed[:3]}"})
    # Chuyển mode sau khi tải bù xong (chỉ khi không còn chương thiếu
    # do hết giờ/lỗi: pending còn hoặc failed thì để lượt sau).
    if target_mode != mode and not pending and not failed:
        moved = move_story_folder(bucket, folder, mode, target_mode)
        entry["mode"] = target_mode
        entry["status"] = status
        report["moved"].append(
            {"key": key, "title": detail["title"], "folder": folder,
             "from": mode, "to": target_mode, "files": moved})
        # info.json status đã ghi đúng status mới trước khi chuyển.
    elif target_mode != mode:
        log(f"  chưa chuyển {mode}->{target_mode}: còn "
            f"{len(pending)} chương chờ, {len(failed)} lỗi")
        return "deferred"
    if pending:
        return "deferred"
    log(f"  DONE {detail['title']}: +{new_chapters} chương, "
        f"{len(labels)}/{len(toc)} có file, skipped {len(skipped)}, "
        f"failed {len(failed)}")
    return "done"


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser(description="Auto cập nhật kho truyện")
    ap.add_argument("--max-stories", type=int, default=2000)
    ap.add_argument("--max-chapters", type=int, default=100000)
    ap.add_argument("--max-minutes", type=int, default=330)
    ap.add_argument("--sources", default="mtc,apptruyenpro,truyencv,"
                                         "tangthuvien")
    ap.add_argument("--dry-run", action="store_true",
                    help="quét + lập kế hoạch, không tải/xoá/chuyển")
    ap.add_argument("--rebuild-state", action="store_true",
                    help="dựng lại state từ listing + progress cũ, "
                         "bỏ state hiện tại (bảo trì)")
    ap.add_argument("--toc-check-cap", type=int, default=300,
                    help="số truyện kiểm tra toc xoay vòng tối đa/lượt")
    args = ap.parse_args()
    token = os.environ.get("HF_TOKEN", "").strip()
    if not token:
        raise SystemExit("HF_TOKEN env var is required (repo secret).")
    sources = [s.strip() for s in args.sources.split(",") if s.strip()]
    unknown = [s for s in sources if s not in SCANNERS]
    if unknown:
        raise SystemExit(f"nguồn không hợp lệ: {unknown}")
    started = time.time()
    deadline = started + args.max_minutes * 60
    run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    bucket = Bucket(token)
    report = {
        "run_ts": run_ts, "started_at": now_iso(), "dry_run": args.dry_run,
        "limits": {"max_stories": args.max_stories,
                   "max_chapters": args.max_chapters,
                   "max_minutes": args.max_minutes,
                   "sources": sources},
        "bucket_before": bucket.bucket_info(),
        "catalog": {}, "source_errors": {}, "queue_stats": {},
        "new_stories": [], "updated_stories": [], "moved": [],
        "deleted_vip": [], "banned": [], "source_banned": [],
        "collisions": [], "gone": [], "folders_adopted": [],
        "duplicate_keys": 0, "info_resolved": 0, "dry_run_plan": [],
        "errors": [], "deferred": 0, "processed": 0}
    log(f"=== AUTO UPDATE {run_ts} dry_run={args.dry_run} "
        f"max_stories={args.max_stories} max_chapters={args.max_chapters} "
        f"max_minutes={args.max_minutes} sources={sources}")
    log(f"bucket trước: {report['bucket_before']}")

    # 1. State + listing folder
    folders_by_mode = {mode: bucket.list_folders(mode) for mode in MODES}
    log(f"folder hiện có: " + ", ".join(
        f"{m}={len(folders_by_mode[m])}" for m in MODES))
    if args.rebuild_state:
        log("REBUILD STATE theo yêu cầu: bỏ state hiện tại, dựng lại "
            "từ listing + progress cũ")
        state, is_bootstrap = None, True
    else:
        state, is_bootstrap = load_state(bucket)
    if is_bootstrap:
        state = bootstrap_from_progress(bucket, folders_by_mode)
    else:
        reconcile_folders(state, folders_by_mode, report)
    report["bootstrap"] = is_bootstrap
    report["state_stories"] = len(state["stories"])

    # 2. Quét catalog (nguồn lỗi bị bỏ qua, không crash)
    scan_deadline = min(deadline, started + 45 * 60)
    catalog, source_errors = scan_catalogs(sources, scan_deadline)
    report["catalog"] = {s: len(v) for s, v in catalog.items()}
    report["source_errors"] = source_errors
    if not catalog:
        report["errors"].append({"error": "mọi nguồn đều lỗi, dừng lượt"})
        _finish(bucket, state, report, started, save_state_flag=True)
        return 1
    catalog_by_key = group_catalog(catalog)
    try:
        snapshot = gzip.compress(json.dumps(
            {s: entries for s, entries in catalog.items()},
            ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
            compresslevel=6)
        bucket.write_bytes_now("_catalog_auto/catalog-latest.json.gz",
                               snapshot)
        log(f"đã lưu catalog snapshot {len(snapshot) / 1e6:.2f}MB gz")
    except Exception as e:
        log(f"lưu catalog snapshot lỗi (bỏ qua): {e}")
    log(f"catalog gộp: {len(catalog_by_key)} key duy nhất từ "
        f"{sum(len(v) for v in catalog.values())} entry "
        f"({report['catalog']}), lỗi nguồn: {list(source_errors)}")

    # 3. Bổ sung chapters_have còn thiếu + xây hàng đợi
    resolve_unknown_chapters(bucket, state, catalog_by_key, cap=1000,
                             report=report)
    tasks = build_queue(state, catalog_by_key, set(catalog), report)
    log(f"hàng đợi: {report['queue_stats']}")

    # 4. Xử lý theo giới hạn
    budget = {"chapters_left": args.max_chapters, "stories_done": 0}
    deferred_keys = []
    toc_checks_done = 0
    processed = 0
    for task in tasks:
        if processed >= args.max_stories:
            deferred_keys.append(task["key"])
            continue
        if time.time() > deadline:
            deferred_keys.append(task["key"])
            continue
        if task["kind"] == "toc_check":
            if toc_checks_done >= args.toc_check_cap:
                continue  # pool xoay vòng, không tính pending
            toc_checks_done += 1
        if budget["chapters_left"] <= 0 and budget["stories_done"] > 0:
            deferred_keys.append(task["key"])
            continue
        try:
            result = process_task(bucket, state, task, budget, deadline,
                                  report, dry_run=args.dry_run)
        except Exception as e:
            log(f"LỖI xử lý {task['key']}: {e}")
            report["errors"].append(
                {"key": task["key"],
                 "title": task["chosen"]["title"],
                 "source": task["chosen"]["source"],
                 "error": str(e)[:300]})
            result = "deferred"
        processed += 1
        if result == "deferred":
            deferred_keys.append(task["key"])
        # Lưu state định kỳ để crash không mất tiến độ/banned.
        if processed % 25 == 0 and not args.dry_run:
            try:
                bucket.flush()
                save_state(bucket, state)
            except Exception as e:
                log(f"lưu state định kỳ lỗi: {e}")
    report["processed"] = processed
    report["deferred"] = len(deferred_keys)
    if not args.dry_run:
        state["pending"] = deferred_keys[:5000]
    _finish(bucket, state, report, started, save_state_flag=True)
    return 0


def _finish(bucket, state, report, started, save_state_flag):
    try:
        bucket.flush()
    except Exception as e:
        log(f"flush cuối lỗi: {e}")
        report["errors"].append({"error": f"flush cuối: {e}"[:300]})
    report["bucket_after"] = bucket.bucket_info()
    before = (report.get("bucket_before") or {}).get("total_files")
    after = (report["bucket_after"] or {}).get("total_files")
    report["bucket_delta_files"] = (
        after - before if isinstance(before, int)
        and isinstance(after, int) else None)
    report["files_added_by_tool"] = bucket.files_added
    report["files_deleted_by_tool"] = bucket.files_deleted
    report["finished_at"] = now_iso()
    report["duration_seconds"] = round(time.time() - started)
    report["summary"] = {
        "new_stories": len(report["new_stories"]),
        "new_chapters": sum(r["new_chapters"]
                            for r in report["new_stories"]
                            + report["updated_stories"]),
        "updated_stories": len(report["updated_stories"]),
        "moved": len(report["moved"]),
        "deleted_vip": len(report["deleted_vip"]),
        "banned": len(report["banned"]),
        "source_banned": len(report["source_banned"]),
        "errors": len(report["errors"]),
        "deferred": report["deferred"]}
    if save_state_flag:
        try:
            save_state(bucket, state)
        except Exception as e:
            log(f"lưu state lỗi: {e}")
            report["errors"].append({"error": f"lưu state: {e}"[:300]})
    payload = json.dumps(report, ensure_ascii=False, indent=1)
    try:
        bucket.write_bytes_now(
            f"{REPORT_DIR}/{report['run_ts']}.json", payload)
        bucket.write_bytes_now(f"{REPORT_DIR}/latest.json", payload)
    except Exception as e:
        log(f"ghi báo cáo lỗi: {e}")
    log("=== KẾT QUẢ " + json.dumps(report["summary"], ensure_ascii=False)
        + f" | bucket {before} -> {after} "
          f"(delta {report['bucket_delta_files']})"
        + f" | {report['duration_seconds']}s"
        + f" | báo cáo {REPORT_DIR}/{report['run_ts']}.json")
    if report["source_errors"]:
        log(f"nguồn lỗi trong lượt: {report['source_errors']}")


if __name__ == "__main__":
    sys.exit(main())
