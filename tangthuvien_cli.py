#!/usr/bin/env python3
"""CLI tool tải Tàng Thư Viện.

Modes:
  catalog                     liệt kê truyện đã hoàn thành (đếm + tổng chương)
  test-local [--out DIR]      tải trọn truyện ngắn nhất vào thư mục local
  run --shard K/N             tải shard K/N vào bucket (cần HF_TOKEN)
      [--max-stories S] [--max-minutes M]
  status                      xem progress của Actions shard trong bucket

Progress Actions: _catalog_tangthuvien/actions/progress-shard<K>of<N>.json
Catalog chung:    _catalog_tangthuvien/stories.json (shard 0 ghi)
Chương đã có trong folder truyện luôn bị bỏ qua (anti-dupe với Space).
"""
import argparse, json, os, sys, tempfile, time
from pathlib import Path

import tangthuvien as tt


def get_token():
    token = os.environ.get("HF_TOKEN", "").strip()
    if not token:
        raise SystemExit("HF_TOKEN env var is required (repo secret).")
    return token


def bucket_storage():
    return tt.BucketStorage(
        get_token(), Path(tempfile.gettempdir()) / "tangthuvien-staging")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["catalog", "test-local", "run", "status"])
    ap.add_argument("--shard", default="0/1")
    ap.add_argument("--max-stories", type=int, default=0)
    ap.add_argument("--max-minutes", type=int, default=330)
    ap.add_argument("--out", default="test-output")
    args = ap.parse_args()
    client = tt.Client()

    if args.mode == "catalog":
        books = tt.fetch_catalog(client)
        total_ch = sum(b.get("last_chapter") or 0 for b in books)
        known = sum(1 for b in books if b.get("last_chapter"))
        by_type = {}
        for b in books:
            by_type[b.get("translate_type")] = by_type.get(
                b.get("translate_type"), 0) + 1
        print(json.dumps({"stories": len(books), "known_chapter_counts": known,
                          "total_last_chapter": total_ch,
                          "by_translate_type": by_type},
                         ensure_ascii=False, indent=1))
        shortest = sorted([b for b in books if b.get("last_chapter")],
                          key=lambda b: b["last_chapter"])[:5]
        for b in shortest:
            print(f"ngắn: {b['last_chapter']} chương | {b['title']} | {b['slug']}")
        return 0

    if args.mode == "test-local":
        books = tt.fetch_catalog(client)
        cand = [b for b in books if b.get("last_chapter")]
        cand.sort(key=lambda b: b["last_chapter"])
        book = cand[0]
        print(f"Test truyện ngắn nhất: {book['title']} "
              f"({book['last_chapter']} chương theo catalog)")
        storage = tt.LocalStorage(args.out)
        progress = {"stories": {}}
        rel = f"{tt.CATALOG_DIR}/local-test/progress.json"
        ran, stopped = tt.run_books(client, storage, [book], progress, rel)
        rec = progress["stories"][book["slug"]]
        folder = Path(args.out) / tt.PREFIX / rec["folder"]
        files = sorted(p.name for p in folder.iterdir())
        txts = [f for f in files if f.endswith(".txt")]
        info = json.loads((folder / "info.json").read_text(encoding="utf-8"))
        print(json.dumps({"rec": rec, "files": len(files),
                          "txt_chapters": len(txts),
                          "has_cover": "cover.png" in files,
                          "info_total_chapters": info["total_chapters"],
                          "info_chapters_list": len(info["chapters"]),
                          "folder": str(folder)},
                         ensure_ascii=False, indent=1))
        ok = (rec["status"] in ("done", "partial")
              and len(txts) == info["total_chapters"] == len(info["chapters"]))
        print("TEST", "PASS" if ok else "FAIL")
        return 0 if ok else 1

    shard_s, _, n_s = args.shard.partition("/")
    shard, shards = int(shard_s), max(1, int(n_s or "1"))
    progress_rel = (f"{tt.CATALOG_DIR}/actions/"
                    f"progress-shard{shard}of{shards}.json")
    storage = bucket_storage()

    if args.mode == "status":
        catalog = storage.read_json(f"{tt.CATALOG_DIR}/stories.json") or []
        progress = storage.read_json(progress_rel) or {"stories": {}}
        print(json.dumps(tt.progress_summary(progress, len(catalog)),
                         ensure_ascii=False, indent=1))
        return 0

    # run
    deadline = time.time() + args.max_minutes * 60
    books = tt.fetch_catalog(client)
    print(f"Catalog: {len(books)} truyện đã hoàn thành", flush=True)
    if shard == 0:
        storage.write_json(f"{tt.CATALOG_DIR}/stories.json", books)
    mine = [b for i, b in enumerate(books) if i % shards == shard]
    progress = storage.read_json(progress_rel) or {"stories": {}}
    done = sum(1 for r in progress["stories"].values()
               if r.get("status") in ("done", "partial"))
    print(f"Shard {shard}/{shards}: của tôi {len(mine)} truyện, "
          f"đã xong {done}", flush=True)
    ran, stopped = tt.run_books(client, storage, mine, progress, progress_rel,
                                max_stories=args.max_stories,
                                deadline=deadline)
    print("Kết quả:", json.dumps(
        tt.progress_summary(progress, len(books)), ensure_ascii=False),
        f"| chạy lượt này {ran} truyện, stopped={stopped}", flush=True)
    return 2 if stopped else 0


if __name__ == "__main__":
    sys.exit(main())
