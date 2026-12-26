#!/usr/bin/env python3
"""Tạo lại KhoTruyen/catalog.json + catalog-lite.json sau mỗi lượt Auto Update.

Young chốt 2026-12-26. Catalog truyện trên bucket
uri410/NovelBook_TruyenCloud trước đây tạo tay một lần (2026-12-18,
35.974 truyện) rồi đứng yên trong khi kho lớn dần. Script này chạy sau
mỗi lượt Auto Update thành công (workflow .github/workflows/regen-catalog.yml,
trigger workflow_run) và chạy tay được qua workflow_dispatch.

Cách merge (tăng dần, không quét lại toàn kho):
  - Tải catalog.json + catalog-lite.json hiện tại và state
    _catalog_auto/state.json.gz từ bucket.
  - Truyện đã có trong catalog: giữ nguyên title/author/description,
    cập nhật status/total_chapters/path/cover/info theo state (kể cả
    khi truyện chuyển DangRa<->DaXong, khớp theo folder).
  - Truyện mới (có trong state, chưa có trong catalog): tải info.json
    của truyện đó từ bucket để lấy author/description/total_chapters,
    HEAD cover.png để biết có bìa hay không.
  - Truyện không còn trong state (banned/gone/mất mode): bỏ khỏi catalog.
  - Giữ nguyên schema/thứ tự key của 2 file cũ; catalog-lite = catalog
    bỏ field description. Metadata generated_at/total/daxong/dangra/
    missing được tính lại.

An toàn (không bao giờ làm catalog nhỏ đi/hỏng vì lỗi tạm thời):
  - Tải catalog/state lỗi hoặc số lượng bất thường -> abort, không upload.
  - info.json của 1 truyện mới lỗi sau retry -> vẫn đưa truyện vào
    catalog bằng dữ liệu tối thiểu từ state và đếm lỗi; lỗi > 5% số
    truyện mới -> abort, không upload.
  - Tổng mới hụt > 2% so với catalog cũ hoặc bỏ > 500 truyện cũ ->
    abort, không upload (state có thể đang hỏng).
  - Upload cả 2 file trong 1 lần batch sau khi mọi kiểm tra đều qua.

Chạy local kiểm tra (không upload, tải qua HTTPS public nếu không có token):
    python auto/regen_catalog.py --dry-run
Chạy thật (cần secret HF_TOKEN như auto_update.py):
    HF_TOKEN=<token> python auto/regen_catalog.py
"""
import argparse
import gzip
import json
import os
import random
import sys
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

BUCKET = "uri410/NovelBook_TruyenCloud"
BASE_URL = f"https://huggingface.co/buckets/{BUCKET}/resolve/"
CATALOG_REL = "KhoTruyen/catalog.json"
CATALOG_LITE_REL = "KhoTruyen/catalog-lite.json"
STATE_REL = "_catalog_auto/state.json.gz"
MODES = ("DaXong", "DangRa")
STATUS_OF_MODE = {"DaXong": "Hoàn Thành", "DangRa": "Đang Ra"}
VN_TZ = timezone(timedelta(hours=7))
FETCH_WORKERS = 12
MAX_FETCH_FAIL_RATIO = 0.05
MAX_SHRINK_RATIO = 0.02
MAX_DROPPED = 500
MIN_SANE_TOTAL = 10000


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def abort(msg):
    log(f"ABORT (không upload catalog): {msg}")
    raise SystemExit(1)


# ---------------------------------------------------------------------------
# Bucket access: cùng pattern với auto_update.py (HfApi + batch_bucket_files,
# token từ env HF_TOKEN). Không có token (chạy local --dry-run) thì đọc qua
# HTTPS public resolve; upload luôn bắt buộc có token.
# ---------------------------------------------------------------------------
class Bucket:
    def __init__(self, token):
        self.token = token
        self.api = None
        if token:
            from huggingface_hub import HfApi
            self.api = HfApi(token=token)
        self.session = requests.Session()

    def read_bytes(self, rel):
        if self.api is not None:
            import tempfile
            tmp = Path(tempfile.mkdtemp()) / "x.bin"
            self.api.download_bucket_files(
                BUCKET, [(rel, str(tmp))], raise_on_missing_files=True)
            return tmp.read_bytes()
        r = self.session.get(BASE_URL + urllib.parse.quote(rel), timeout=300)
        r.raise_for_status()
        return r.content

    def write_files(self, files):
        """files: [(bytes, remote)] ghi trong 1 lần batch, retry 3 lần."""
        if not self.token:
            abort("thiếu HF_TOKEN, không upload được")
        from huggingface_hub import batch_bucket_files
        for attempt in range(3):
            try:
                batch_bucket_files(BUCKET, add=files, token=self.token)
                return
            except Exception as e:
                log(f"  upload lỗi lần {attempt + 1}: {e}")
                if attempt == 2:
                    raise
                time.sleep(5 * (attempt + 1) + random.uniform(0, 3))


def resolve_url(rel):
    return BASE_URL + urllib.parse.quote(rel)


# ---------------------------------------------------------------------------
# Tải info.json + kiểm tra cover.png cho truyện mới (song song, có retry)
# ---------------------------------------------------------------------------
def _backoff(attempt, response=None):
    wait = 3 * (2 ** attempt) + random.uniform(0, 2)
    if response is not None and response.status_code == 429:
        try:
            wait = max(wait, min(60, float(
                response.headers.get("Retry-After", 0))))
        except (TypeError, ValueError):
            pass
    time.sleep(wait)


def fetch_info(session, path):
    """info.json của truyện mới; None = lỗi/không có sau mọi retry.

    Lượt chạy tay đầu tiên (2026-12-26) 32 worker burst khiến 132/1620
    request lỗi (nghi 429) và guard >5% abort đúng thiết kế; nên giữ
    concurrency thấp + backoff dài + tôn trọng Retry-After.
    """
    for attempt in range(5):
        try:
            r = session.get(resolve_url(f"{path}/info.json"), timeout=30)
            if r.status_code == 404:
                return None  # không có info.json, retry cũng vậy
            if r.status_code == 429 or r.status_code >= 500:
                if attempt < 4:
                    _backoff(attempt, r)
                    continue
                return None
            r.raise_for_status()
            return r.json()
        except Exception:
            if attempt < 4:
                _backoff(attempt)
    return None


def check_cover(session, path):
    """cover.png có tồn tại không (info.json luôn ghi cover.png kể cả
    khi file thiếu, nên phải HEAD kiểm tra thật như bản catalog cũ)."""
    for attempt in range(5):
        try:
            r = session.head(resolve_url(f"{path}/cover.png"),
                             timeout=30, allow_redirects=True)
            if r.status_code in (200, 404):
                return r.status_code == 200
            if attempt < 4:
                _backoff(attempt, r)
        except Exception:
            if attempt < 4:
                _backoff(attempt)
    return False


def build_entry(title, author, description, mode, total_chapters, cover, path):
    """Entry catalog.json đúng thứ tự key của file cũ."""
    return {
        "title": title,
        "author": author,
        "description": description,
        "status": STATUS_OF_MODE[mode],
        "total_chapters": total_chapters,
        "cover": cover,
        "path": path,
        "info": resolve_url(f"{path}/info.json"),
    }


def main():
    ap = argparse.ArgumentParser(description="Tạo lại catalog.json/catalog-lite.json")
    ap.add_argument("--dry-run", action="store_true",
                    help="chỉ merge + báo cáo, không upload")
    args = ap.parse_args()

    token = os.environ.get("HF_TOKEN", "").strip()
    if not token and not args.dry_run:
        raise SystemExit("HF_TOKEN env var is required (repo secret).")
    bucket = Bucket(token)

    # --- Tải catalog cũ + state; lỗi bất kỳ -> abort, giữ nguyên catalog ---
    try:
        old_catalog = json.loads(bucket.read_bytes(CATALOG_REL).decode("utf-8"))
        old_lite = json.loads(bucket.read_bytes(CATALOG_LITE_REL).decode("utf-8"))
        state = json.loads(gzip.decompress(bucket.read_bytes(STATE_REL)))
    except SystemExit:
        raise
    except Exception as e:
        abort(f"tải catalog/state từ bucket lỗi: {e}")

    old_stories = old_catalog.get("stories") or []
    old_meta = old_catalog.get("metadata") or {}
    state_stories = state.get("stories") or {}
    if len(old_stories) < MIN_SANE_TOTAL:
        abort(f"catalog cũ chỉ có {len(old_stories)} truyện, bất thường")
    if len(old_lite.get("stories") or []) != len(old_stories):
        abort("catalog.json và catalog-lite.json lệch số truyện, dừng để kiểm tra")

    # Truyện đang có folder thật theo state (bỏ banned/gone/mất mode).
    live = {}  # path -> state entry
    for entry in state_stories.values():
        mode, folder = entry.get("mode"), entry.get("folder")
        if mode in MODES and folder and not entry.get("banned") \
                and not entry.get("gone"):
            live[f"KhoTruyen/{mode}/{folder}"] = entry
    if len(live) < MIN_SANE_TOTAL:
        abort(f"state chỉ có {len(live)} truyện có folder, bất thường")
    log(f"catalog cũ: {len(old_stories)} truyện "
        f"(generated_at={old_meta.get('generated_at')}); "
        f"state: {len(state_stories)} entry, {len(live)} truyện có folder "
        f"(updated_at={state.get('updated_at')})")

    # Index catalog cũ theo path, dự phòng theo folder (truyện chuyển mode).
    old_by_path = {s["path"]: s for s in old_stories}
    old_by_folder = {}
    for s in old_stories:
        folder = s["path"].split("/", 2)[2] if s["path"].count("/") >= 2 else None
        if folder:
            old_by_folder.setdefault(folder, []).append(s)

    merged = {}   # path -> entry mới
    to_fetch = []  # (path, state entry) truyện mới cần info.json
    kept = moved = 0
    for path, entry in live.items():
        mode, folder = entry["mode"], entry["folder"]
        old = old_by_path.get(path)
        if old is None:
            cands = old_by_folder.get(folder) or []
            if len(cands) == 1 and cands[0]["path"] not in live:
                old = cands[0]  # truyện chuyển DangRa<->DaXong
                moved += 1
        if old is None:
            to_fetch.append((path, entry))
            continue
        kept += 1
        chapters = entry.get("chapters_have") or old.get("total_chapters") or 0
        cover = resolve_url(f"{path}/cover.png") if old.get("cover") else None
        merged[path] = build_entry(
            old.get("title") or entry.get("title") or folder,
            old.get("author") or "",
            old.get("description") or "",
            mode, chapters, cover, path)

    # dropped = truyện cũ không được giữ lại (kể cả qua chuyển mode)
    kept_old_ids = set()
    for path, entry in live.items():
        old = old_by_path.get(path)
        if old is None:
            cands = old_by_folder.get(entry["folder"]) or []
            if len(cands) == 1 and cands[0]["path"] not in live:
                old = cands[0]
        if old is not None:
            kept_old_ids.add(id(old))
    dropped = [s for s in old_stories if id(s) not in kept_old_ids]
    log(f"giữ {kept} truyện cũ (trong đó {moved} chuyển mode), "
        f"bỏ {len(dropped)} truyện không còn trong state, "
        f"thêm mới {len(to_fetch)} truyện")

    # --- Tải info.json cho truyện mới ---
    fetched = failed = 0
    if to_fetch:
        session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(
            pool_connections=FETCH_WORKERS, pool_maxsize=FETCH_WORKERS)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        # GET info.json và HEAD cover.png chạy song song (bucket resolve
        # ~3-4s/request; lượt bắt kịp đầu tiên ~1.600 truyện mới).
        infos, covers = {}, {}
        with ThreadPoolExecutor(max_workers=FETCH_WORKERS) as pool:
            futures = {}
            for p, e in to_fetch:
                futures[pool.submit(fetch_info, session, p)] = ("info", p)
                futures[pool.submit(check_cover, session, p)] = ("cover", p)
            done = 0
            for fut in as_completed(futures):
                done += 1
                if done % 400 == 0:
                    log(f"  tải truyện mới {done}/{len(futures)} request")
                kind, path = futures[fut]
                try:
                    result = fut.result()
                except Exception:
                    result = None if kind == "info" else False
                (infos if kind == "info" else covers)[path] = result
        failed_paths = [p for p, _ in to_fetch if infos.get(p) is None]
        if failed_paths:
            log(f"  retry info.json lỗi ở nhịp chậm: {len(failed_paths)} truyện")
            with ThreadPoolExecutor(max_workers=4) as pool:
                for path, info in zip(
                        failed_paths,
                        pool.map(lambda p: fetch_info(session, p),
                                 failed_paths)):
                    if info is not None:
                        infos[path] = info
        for path, entry in to_fetch:
            mode, folder = entry["mode"], entry["folder"]
            info, has_cover = infos.get(path), covers.get(path, False)
            if info is None:
                failed += 1
                merged[path] = build_entry(
                    entry.get("title") or folder, "", "", mode,
                    entry.get("chapters_have") or 0, None, path)
            else:
                fetched += 1
                chapters = info.get("total_chapters") \
                    or len(info.get("chapters") or []) \
                    or entry.get("chapters_have") or 0
                merged[path] = build_entry(
                    info.get("title") or entry.get("title") or folder,
                    info.get("author") or "",
                    info.get("description") or "",
                    mode, chapters,
                    resolve_url(f"{path}/cover.png") if has_cover else None,
                    path)
        log(f"tải info.json truyện mới: {fetched} ok, {failed} lỗi "
            f"(vẫn đưa vào catalog bằng dữ liệu state)")
        if failed > MAX_FETCH_FAIL_RATIO * len(to_fetch):
            abort(f"info.json lỗi {failed}/{len(to_fetch)} "
                  f"(> {MAX_FETCH_FAIL_RATIO:.0%}), nghi bucket/nguồn hỏng")

    # --- Kiểm tra sanity trước khi ghi ---
    stories = [merged[p] for p in live]  # đúng tập truyện live của state
    total = len(stories)
    daxong = sum(1 for p in live if live[p]["mode"] == "DaXong")
    dangra = total - daxong
    if total != len(live):
        abort(f"tổng merge {total} != truyện live trong state {len(live)}")
    if total < len(old_stories) * (1 - MAX_SHRINK_RATIO):
        abort(f"tổng mới {total} hụt > {MAX_SHRINK_RATIO:.0%} so với "
              f"catalog cũ {len(old_stories)}")
    if len(dropped) > MAX_DROPPED:
        abort(f"bỏ tới {len(dropped)} truyện cũ (> {MAX_DROPPED}), "
              f"nghi state hỏng")

    # Thứ tự như file cũ: block DaXong trước, DangRa sau; trong block
    # xếp theo tên truyện.
    stories.sort(key=lambda s: (0 if s["status"] == "Hoàn Thành" else 1,
                                s["title"].casefold(), s["path"]))
    metadata = {
        "generated_at": datetime.now(VN_TZ).isoformat(),
        "total": total,
        "daxong": daxong,
        "dangra": dangra,
        "bucket": BUCKET,
        "base_url": BASE_URL,
        "missing": {
            "cover": sum(1 for s in stories if not s["cover"]),
            "author": sum(1 for s in stories if not s["author"]),
            "description": sum(1 for s in stories if not s["description"]),
        },
    }
    catalog = {"metadata": metadata, "stories": stories}
    lite_stories = [{k: v for k, v in s.items() if k != "description"}
                    for s in stories]
    lite = {"metadata": metadata, "stories": lite_stories}
    catalog_bytes = json.dumps(catalog, ensure_ascii=False).encode("utf-8")
    lite_bytes = json.dumps(lite, ensure_ascii=False).encode("utf-8")

    log(f"catalog mới: total={total} (DaXong={daxong}, DangRa={dangra}), "
        f"missing={metadata['missing']}, "
        f"catalog.json={len(catalog_bytes)} bytes, "
        f"catalog-lite.json={len(lite_bytes)} bytes")
    if dropped:
        log("truyện bị bỏ: " + "; ".join(s["title"] for s in dropped[:20])
            + (" ..." if len(dropped) > 20 else ""))

    if args.dry_run:
        log("dry-run: không upload")
        return
    bucket.write_files([(catalog_bytes, CATALOG_REL),
                        (lite_bytes, CATALOG_LITE_REL)])
    log(f"đã upload {CATALOG_REL} + {CATALOG_LITE_REL} lên bucket {BUCKET}")


if __name__ == "__main__":
    main()
