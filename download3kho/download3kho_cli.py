#!/usr/bin/env python3
"""CLI tool tải 3 kho (MTC + AppTruyenPro + TruyệnCV.io).

Modes:
  run --shard K/40 [--max-stories S] [--max-minutes M] [--threads T]
      tải lát K vào bucket (cần HF_TOKEN); lát 0 seed plan lên bucket.
  test-local --source mtc|apptruyenpro|truyencv [--id ID|--slug SLUG]
      [--out DIR]  tải trọn 1 truyện vào thư mục local, không upload.
  test-upload --source mtc --id ID
      tải trọn 1 truyện thật lên bucket để verify cấu trúc (HF_TOKEN).
  status --shard K/40   xem progress lát Actions trong bucket.

Progress Actions: _catalog_3kho/actions/progress-shard<K>of40.json
Plan chung:       _catalog_3kho/stories.json (lát 0 seed từ plan kèm)
"""
import argparse
import json
import os
import sys
import tempfile
import time
from pathlib import Path

import download3kho as dk


def get_token():
    token = os.environ.get("HF_TOKEN", "").strip()
    if not token:
        raise SystemExit("HF_TOKEN env var is required (repo secret).")
    return token


def bucket_storage():
    return dk.BucketStorage(
        get_token(), Path(tempfile.gettempdir()) / "download3kho-staging")


def pick_story(books, source, sid, slug):
    cands = [b for b in books if b["source"] == source]
    if sid:
        book = next((b for b in cands if str(b.get("id")) == str(sid)), None)
    elif slug:
        book = next((b for b in cands if b.get("slug") == slug), None)
    else:
        book = min(cands, key=lambda b: b.get("chapters_est") or 10 ** 9)
    if not book:
        raise SystemExit(f"không thấy truyện {source} id={sid} slug={slug}")
    return book


def verify_local(out, book, rec):
    folder = Path(out) / rec["prefix"] / rec["folder"]
    files = sorted(p.name for p in folder.iterdir()) if folder.exists() else []
    txts = [f for f in files if f.endswith(".txt")]
    info = json.loads((folder / "info.json").read_text(encoding="utf-8"))
    sample = ""
    if txts:
        sample = (folder / txts[0]).read_text(encoding="utf-8")[:200]
    print(json.dumps({
        "rec_status": rec["status"], "chapters": rec.get("chapters"),
        "toc_total": rec.get("toc_total"),
        "skipped_locked": len(rec.get("skipped_locked") or []),
        "skipped_empty": len(rec.get("skipped_empty") or []),
        "files": files, "txt_chapters": len(txts),
        "has_cover": "cover.png" in files,
        "info_keys": sorted(info.keys()),
        "info_total_chapters": info["total_chapters"],
        "info_chapters_list": len(info["chapters"]),
        "info_status": info["status"], "folder": str(folder),
        "sample_head": sample}, ensure_ascii=False, indent=1))
    ok = (rec["status"] in ("done", "partial")
          and len(txts) == len(info["chapters"])
          and sorted(info.keys()) == ["author", "chapters", "cover",
                                      "description", "status", "title",
                                      "total_chapters"])
    print("TEST", "PASS" if ok else "FAIL")
    return 0 if ok else 1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["run", "test-local", "test-upload",
                                     "status"])
    ap.add_argument("--shard", default="0/40")
    ap.add_argument("--max-stories", type=int, default=0)
    ap.add_argument("--max-minutes", type=int, default=330)
    ap.add_argument("--threads", type=int, default=6)
    ap.add_argument("--out", default="test-output")
    ap.add_argument("--source", default="mtc")
    ap.add_argument("--id", default="")
    ap.add_argument("--slug", default="")
    args = ap.parse_args()

    shard_s, _, n_s = args.shard.partition("/")
    shard, shards = int(shard_s), max(1, int(n_s or "40"))
    progress_rel = (f"{dk.CATALOG_DIR}/actions/"
                    f"progress-shard{shard}of{shards}.json")

    if args.mode == "test-local":
        plan = dk.load_bundled_plan()
        books = plan["stories"]
        book = pick_story(books, args.source, args.id, args.slug)
        print(f"Test local [{book['source']}] {book['title']} "
              f"chapters_est={book.get('chapters_est')}", flush=True)
        storage = dk.LocalStorage(args.out)
        progress = {"stories": {}}
        rel = f"{dk.CATALOG_DIR}/local-test/progress.json"
        dk.run_books(storage, [book], progress, rel, threads=1)
        rec = progress["stories"][dk.story_key(book)]
        return verify_local(args.out, book, rec)

    storage = bucket_storage()

    if args.mode == "test-upload":
        books = dk.load_plan(storage, seed_allowed=True)
        book = pick_story(books, args.source, args.id, args.slug)
        print(f"Test upload [{book['source']}] {book['title']} -> "
              f"{dk.story_prefix(book)}/{dk.safe_name(book['title'])}",
              flush=True)
        progress = {"stories": {}}
        rel = f"{dk.CATALOG_DIR}/test-upload/progress.json"
        dk.run_books(storage, [book], progress, rel, threads=1)
        rec = progress["stories"][dk.story_key(book)]
        print(json.dumps(rec, ensure_ascii=False, indent=1))
        return 0 if rec["status"] in ("done", "partial") else 1

    if args.mode == "status":
        books = dk.load_plan(storage)
        progress = storage.read_json(progress_rel) or {"stories": {}}
        print(json.dumps(dk.progress_summary(progress, len(books)),
                         ensure_ascii=False, indent=1))
        return 0

    # run
    deadline = time.time() + args.max_minutes * 60
    books = dk.load_plan(storage, seed_allowed=(shard == 0),
                         poll_seconds=0 if shard == 0 else 120)
    mine = dk.lane_books(books, shard, shards)
    progress = storage.read_json(progress_rel) or {"stories": {}}
    done = sum(1 for r in progress["stories"].values()
               if r.get("status") in ("done", "partial",
                                      "skipped_existing"))
    print(f"Lát {shard}/{shards}: của tôi {len(mine)} truyện, "
          f"đã xong {done}, {args.threads} luồng, "
          f"max {args.max_minutes} phút", flush=True)
    ran, stopped = dk.run_books(
        storage, mine, progress, progress_rel,
        max_stories=args.max_stories, deadline=deadline,
        threads=args.threads)
    print("Kết quả:", json.dumps(
        dk.progress_summary(progress, len(books)), ensure_ascii=False),
        f"| chạy lượt này {ran} truyện, stopped={stopped}, "
        f"circuit={dk.circuit_hits()}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
