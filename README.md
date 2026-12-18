# NovelBook Downloader — Tool AUTO cập nhật kho truyện

Repo này chứa **tool AUTO cập nhật kho truyện** chạy trên GitHub Actions
mỗi 6 giờ: quét catalog Tàng Thư Viện + MTC + AppTruyenPro + TruyệnCV.io,
tải truyện mới/chương mới vào bucket Hugging Face
`uri410/NovelBook_TruyenCloud` (`KhoTruyen/DaXong|DangRa`), chuyển folder
theo trạng thái Hoàn Thành/Đang Ra, và xoá + banned truyện có chương
khoá/VIP/coin (không bypass).

- Workflow: `.github/workflows/auto-update.yml` (cron `17 */6 * * *` UTC
  + chạy tay với giới hạn `max_stories/max_chapters/max_minutes`,
  `dry_run`, `sources`).
- Code: `auto/auto_update.py`; adapter Tàng Thư Viện
  (`tangthuvien.py`, `vbook_engine.py`, `ext/`, `assets/`) và adapter
  MTC/AppTruyenPro/TruyệnCV.io (`download3kho/download3kho.py`) được giữ
  lại cho tool AUTO.
- Secret cần có: `HF_TOKEN` (quyền ghi bucket), đã có sẵn.
- State + báo cáo mỗi lượt nằm trong bucket tại `_catalog_auto/`.

Chi tiết mục đích, lịch, quy tắc, cách chạy tay/tắt schedule:
**[auto/README.md](auto/README.md)**.

Workflow tải hàng loạt cũ (`download-tangthuvien.yml`,
`download-3kho.yml`) đã bị xoá ngày 2026-12-18 khi chuyển sang tool AUTO.
