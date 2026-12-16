#!/usr/bin/env python3
"""Core tải Tàng Thư Viện (tangthuvien.org) — truyện đã hoàn thành.

Dùng chung cho GitHub Actions và HF Space. Đích trong bucket
uri410/NovelBook_TruyenCloud:
  KhoTruyen/DaXong/<folder tên truyện>/info.json + cover.png
                                        + NNNN - <tên chương>.txt

API (đã test thật 2026-12-16, ẩn danh):
  Catalog  GET /api/book?status=COMPLETED&page=N&size=50
  Detail   GET /api/book/id/<id>
  Toc      GET /api/chapter/select-list?bookId=<id>   (isLock = khoá/VIP)
  Chapter  GET /api/v2/chapters/<id>, content = base64(AES-256-CBC)+"."+base64(IV)
Chương khoá bị bỏ qua và ghi skipped, không bypass. HTTP 429/403 dừng
toàn bộ vòng chạy (StopRun) để resume sau, không hammer.
"""
import base64, html as htmlmod, io, json, random, re, subprocess, time
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

import requests

API = "https://api.apptruyen.lol"
SITE = "https://tangthuvien.org"
BUCKET = "uri410/NovelBook_TruyenCloud"
PREFIX = "KhoTruyen/DaXong"
CATALOG_DIR = "_catalog_tangthuvien"
AES_KEY = base64.b64decode("KEBsZLZ/tAWRnep69QA8rfeCufLtunbeCyDLJ/v2DjY=")
UA = ("Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0 Mobile Safari/537.36")
CHAPTER_DELAY = 2.0
API_DELAY = 1.5


class StopRun(Exception):
    """429/403: dừng mọi thứ, lưu state, resume sau."""


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


class Client:
    def __init__(self):
        self.s = requests.Session()
        self.s.headers.update({"User-Agent": UA,
                               "Accept": "application/json, text/html"})
        self._last = 0.0

    def _pace(self, min_gap):
        wait = self._last + min_gap + random.uniform(0, 0.8) - time.time()
        if wait > 0:
            time.sleep(wait)
        self._last = time.time()

    def get(self, url, min_gap=API_DELAY, retries=3, params=None):
        last = None
        for attempt in range(retries):
            self._pace(min_gap)
            try:
                r = self.s.get(url, params=params, timeout=40)
            except requests.RequestException as e:
                last = e
                time.sleep(10 * (attempt + 1))
                continue
            if r.status_code in (429, 403):
                raise StopRun(f"HTTP {r.status_code} at {url}")
            if r.status_code >= 500:
                last = RuntimeError(f"HTTP {r.status_code} at {url}")
                time.sleep(10 * (attempt + 1))
                continue
            return r
        raise RuntimeError(f"GET failed after {retries} tries: {url} ({last})")

    def get_json(self, url, min_gap=API_DELAY, params=None):
        r = self.get(url, min_gap=min_gap, params=params)
        if r.status_code != 200:
            raise RuntimeError(f"HTTP {r.status_code} at {url}")
        return r.json()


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
    """Toàn bộ truyện COMPLETED. Trả list dict gọn."""
    out, page = [], 1
    while True:
        j = client.get_json(f"{API}/api/book",
                            params={"status": "COMPLETED", "page": page,
                                    "size": 50})
        data = j.get("data") or []
        meta = j.get("meta") or {}
        for b in data:
            if b.get("status") != "COMPLETED":
                continue
            out.append({
                "id": b.get("_id"), "slug": b.get("slugId"),
                "title": clean_title(b.get("name")),
                "raw_title": b.get("name"),
                "last_chapter": b.get("lastChapter"),
                "translate_type": b.get("translateType"),
            })
        total_pages = meta.get("totalPages")
        log(f"catalog page {page}/{total_pages or '?'}: +{len(data)} "
            f"(tổng {len(out)}/{meta.get('totalDocs') or '?'})")
        if not data or (total_pages and page >= total_pages):
            break
        page += 1
        if page > 100:
            break
    seen, uniq = set(), []
    for b in out:
        if b["slug"] in seen:
            continue
        seen.add(b["slug"])
        uniq.append(b)
    return uniq


def is_locked(v):
    return v is True or v == 1 or (
        isinstance(v, str) and v.strip().lower() in ("true", "1"))


def decrypt(packed):
    parts = str(packed or "").split(".", 1)
    ct = base64.b64decode(parts[0])
    iv = base64.b64decode(parts[1]) if len(parts) > 1 and parts[1] else b"\0" * 16
    try:
        from Crypto.Cipher import AES
        raw = AES.new(AES_KEY, AES.MODE_CBC, iv).decrypt(ct)
        pad = raw[-1]
        if 1 <= pad <= 16:
            raw = raw[:-pad]
        return raw.decode("utf-8", "replace")
    except ImportError:
        p = subprocess.run(["openssl", "enc", "-aes-256-cbc", "-d",
                            "-K", AES_KEY.hex(), "-iv", iv.hex()],
                           input=ct, capture_output=True)
        if p.returncode != 0:
            raise RuntimeError(f"openssl decrypt failed: {p.stderr[:120]!r}")
        return p.stdout.decode("utf-8", "replace")


def clean_text(text):
    if "<" in text and ">" in text:
        text = re.sub(r"(?i)<br\s*/?>", "\n", text)
        text = re.sub(r"(?i)</p\s*>", "\n\n", text)
        text = re.sub(r"<[^>]+>", "", text)
        text = htmlmod.unescape(text)
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def author_of(detail):
    a = detail.get("author")
    if isinstance(a, dict) and a.get("name"):
        return a["name"].strip()
    for src in (detail.get("shortDescription") or "",
                detail.get("description") or ""):
        m = re.search(r"Tác giả:\s*([^\n\r<]+)", src)
        if m:
            return m.group(1).strip()
    return ""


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


def fetch_cover_png(client, detail, slug):
    urls = []
    for c in detail.get("cover") or []:
        if isinstance(c, dict) and c.get("url"):
            urls.append(c["url"])
    cands = []
    for u in urls:
        cands += [u.replace("cdn.apptruyen.net", "cdn.truyenonl.net"), u,
                  u.replace("cdn.truyenonl.net", "cdn.apptruyen.net")]
    seen = set()
    for url in cands:
        if url in seen:
            continue
        seen.add(url)
        try:
            r = client.get(url, retries=2)
        except StopRun:
            raise
        except Exception as e:
            log(f"  cover try failed {url}: {e}")
            continue
        if r.status_code == 200 and len(r.content) > 2000:
            png = to_png(r.content)
            if png:
                return png
    if slug:
        try:
            r = client.get(f"{SITE}/{slug}", retries=2)
            m = re.search(r'og:image[^>]*content="([^"]+)"', r.text)
            if m:
                for url in [m.group(1), m.group(1).replace(
                        "cdn.apptruyen.net", "cdn.truyenonl.net")]:
                    rr = client.get(url, retries=2)
                    if rr.status_code == 200 and len(rr.content) > 2000:
                        png = to_png(rr.content)
                        if png:
                            return png
        except StopRun:
            raise
        except Exception as e:
            log(f"  cover og:image failed: {e}")
    return None


# ---------------------------------------------------------------------------
# Storage: local dir / bucket mount (/data) / HF bucket API.
# Interface: existing_files(folder)->set[str]; write_story_file(folder,name,data)
#            read_json(rel)->obj|None; write_json(rel,obj); flush()
# folder = tên folder truyện (dưới PREFIX). rel = path tương đối bucket.
# ---------------------------------------------------------------------------
class LocalStorage:
    """Ghi vào thư mục local có cấu trúc như bucket (test / Space mount)."""

    def __init__(self, root):
        self.root = Path(root)

    def _dir(self, folder):
        return self.root / PREFIX / folder

    def existing_files(self, folder):
        d = self._dir(folder)
        return {p.name for p in d.iterdir() if p.is_file()} if d.exists() else set()

    def write_story_file(self, folder, name, data):
        d = self._dir(folder)
        d.mkdir(parents=True, exist_ok=True)
        p = d / name
        if isinstance(data, str):
            p.write_text(data, encoding="utf-8")
        else:
            p.write_bytes(data)

    def read_json(self, rel):
        p = self.root / rel
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            return None

    def write_json(self, rel, obj):
        p = self.root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(".tmp")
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
        self._pending = []          # (local_path, remote_path)
        self._existing_cache = {}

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
        self._stage(f"{PREFIX}/{folder}/{name}", data)
        self._existing_cache.setdefault(folder, set()).add(name)
        if len(self._pending) >= 50:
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
        self._stage(rel, json.dumps(obj, ensure_ascii=False, indent=1))
        self.flush()

    def flush(self):
        if not self._pending:
            return
        from huggingface_hub import batch_bucket_files
        adds, self._pending = self._pending, []
        batch_bucket_files(BUCKET, add=adds, token=self.token)
        log(f"  flushed {len(adds)} files -> bucket")


def download_story(client, storage, book, stop_flag=None):
    """Tải 1 truyện. Trả rec dict. Chương đã có trong folder thì bỏ qua."""
    title = book["title"]
    folder = safe_name(title)
    book_id = book["id"]
    log(f"== {title} ({book['slug']})")
    detail = (client.get_json(f"{API}/api/book/id/{book_id}").get("data") or {})
    if not detail:
        raise RuntimeError("empty detail")
    toc = (client.get_json(f"{API}/api/chapter/select-list",
                           params={"bookId": book_id}).get("data") or [])
    toc = [c for c in toc if c.get("value")]
    toc.sort(key=lambda c: (c.get("number")
                            if isinstance(c.get("number"), (int, float))
                            else 10 ** 9))
    locked = [c for c in toc if is_locked(c.get("isLock"))]
    skipped = [c.get("number") for c in locked]
    existing = storage.existing_files(folder)
    existing_idx = set()
    for name in existing:
        m = re.match(r"(\d{4}) - .*\.txt$", name)
        if m:
            existing_idx.add(int(m.group(1)))
    log(f"  toc {len(toc)} chương, khoá {len(locked)}, "
        f"đã có sẵn {len(existing_idx)} file chương")

    labels, failed, new = [], [], 0
    for idx, ch in enumerate(toc, 1):
        if stop_flag is not None and stop_flag():
            storage.flush()
            raise StopRun("stopped by user")
        if is_locked(ch.get("isLock")):
            continue
        label = (ch.get("label") or f"Chương {ch.get('number') or idx}").strip()
        labels.append(label)
        if idx in existing_idx:
            continue
        data = (client.get_json(f"{API}/api/v2/chapters/{ch['value']}",
                                min_gap=CHAPTER_DELAY).get("data") or {})
        if is_locked(data.get("isLock")):
            if ch.get("number") not in skipped:
                skipped.append(ch.get("number"))
            labels.pop()
            log(f"  ch {ch.get('number')} khoá lúc tải, bỏ qua")
            continue
        try:
            text = clean_text(decrypt(data.get("content")))
        except Exception as e:
            failed.append({"number": ch.get("number"), "error": str(e)})
            labels.pop()
            log(f"  ch {ch.get('number')} decrypt FAILED: {e}")
            continue
        if len(text) < 30:
            failed.append({"number": ch.get("number"),
                           "error": f"content too short ({len(text)} chars)"})
            labels.pop()
            continue
        label = (data.get("name") or label).strip()
        labels[-1] = label
        storage.write_story_file(folder, chapter_filename(idx, label), text)
        new += 1
        if new % 50 == 0:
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

    cover_missing = "cover.png" not in existing
    if cover_missing:
        png = fetch_cover_png(client, detail, book["slug"])
        if png:
            storage.write_story_file(folder, "cover.png", png)
            cover_missing = False
        else:
            log("  cover MISSING (ghi defect), vẫn ghi info+chương")
    info = {
        "title": title,
        "author": author_of(detail),
        "description": clean_text(detail.get("description")
                                  or detail.get("shortDescription") or ""),
        "status": "Hoàn Thành",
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
              max_stories=0, deadline=None, stop_flag=None):
    """Chạy danh sách truyện, lưu progress sau mỗi truyện. Trả (ran, stopped)."""
    stories = progress.setdefault("stories", {})
    ran = 0
    for book in books:
        rec = stories.get(book["slug"]) or {}
        if rec.get("status") in ("done", "partial"):
            continue
        if max_stories and ran >= max_stories:
            log("Đạt giới hạn số truyện.")
            break
        if deadline and time.time() > deadline:
            log("Hết ngân sách thời gian.")
            break
        if stop_flag is not None and stop_flag():
            log("Dừng theo yêu cầu.")
            break
        try:
            stories[book["slug"]] = download_story(
                client, storage, book, stop_flag=stop_flag)
        except StopRun as e:
            storage.flush()
            stories[book["slug"]] = {
                "title": book["title"], "slug": book["slug"],
                "status": "failed", "error": f"STOPPED: {e} (resume sau)",
                "updated_at": datetime.now(timezone.utc).isoformat()}
            progress["updated_at"] = datetime.now(timezone.utc).isoformat()
            storage.write_json(progress_rel, progress)
            log(f"STOP RUN: {e}. Đã lưu progress; chạy lại để resume.")
            return ran, True
        except Exception as e:
            stories[book["slug"]] = {
                "title": book["title"], "slug": book["slug"],
                "status": "failed", "error": str(e)[:300],
                "updated_at": datetime.now(timezone.utc).isoformat()}
            log(f"FAILED {book['title']}: {e}")
        ran += 1
        progress["updated_at"] = datetime.now(timezone.utc).isoformat()
        storage.write_json(progress_rel, progress)
    return ran, False


def progress_summary(progress, catalog_len=None):
    stories = (progress or {}).get("stories") or {}
    counts = {}
    for r in stories.values():
        counts[r.get("status")] = counts.get(r.get("status"), 0) + 1
    chapters = sum(r.get("chapters") or 0 for r in stories.values())
    return {"catalog": catalog_len, "counts": counts,
            "chapters": chapters, "tracked": len(stories)}
