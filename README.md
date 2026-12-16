# Tool tải Tàng Thư Viện

Tải **toàn bộ truyện đã hoàn thành** của [tangthuvien.org](https://tangthuvien.org)
bằng **extension vBook "Tàng Thư Viện (ORG)" của Alex v1** chạy qua
vBook engine (QuickJS + libvbcrypto) đóng gói trong repo (`ext/`,
`vbook_engine.py`, `assets/`). Catalog/detail/toc/chap đều qua extension;
bản ivanzzz dùng WebView Android nên không chạy trên Linux.
vào bucket Hugging Face `uri410/NovelBook_TruyenCloud`:

```
KhoTruyen/DaXong/<tên truyện>/info.json
KhoTruyen/DaXong/<tên truyện>/cover.png
KhoTruyen/DaXong/<tên truyện>/0001 - <tên chương>.txt
...
```

`info.json`: `title, author, description, status="Hoàn Thành", cover,
total_chapters, chapters[]`. File chương là nội dung thuần, không header.
Chương khoá/VIP bị bỏ qua và ghi `skipped`, không bypass. Gặp HTTP 429/403
tool dừng và lưu progress, chạy lại là resume. Chương đã có trong folder
truyện luôn bị bỏ qua nên GitHub Actions và HF Space không tải trùng nhau.

## Chạy trên GitHub Actions

1. Thêm secret **`HF_TOKEN`** (token Hugging Face có quyền ghi bucket
   `uri410/NovelBook_TruyenCloud`): repo → **Settings → Secrets and
   variables → Actions → New repository secret**.
2. Tab **Actions → Download TangThuVien → Run workflow**, chọn:
   - `shards`: số job song song (mặc định 4)
   - `max_minutes`: ngân sách phút mỗi job (mặc định 330)
   - `max_stories`: số truyện tối đa mỗi job (0 = không giới hạn)
3. Hết giờ/chưa xong thì bấm **Run workflow** lại, tool tự resume từ
   progress `_catalog_tangthuvien/actions/progress-shard<K>of<N>.json`
   trong bucket.

## Chạy local

```bash
pip install -r requirements.txt
python tangthuvien_cli.py catalog        # đếm truyện đã hoàn thành
python tangthuvien_cli.py test-local     # tải thử truyện ngắn nhất ra test-output/
HF_TOKEN=... python tangthuvien_cli.py run --shard 0/4 --max-stories 1
HF_TOKEN=... python tangthuvien_cli.py status --shard 0/4
```

HF Space private `uri410/NovelBook-TangThuVien` chạy cùng core này, gắn
bucket tại `/data`, progress riêng `_catalog_tangthuvien/space/progress.json`.
