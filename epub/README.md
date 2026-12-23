# Epub DaXong

Đóng epub song song cho toàn bộ `KhoTruyen/DaXong/` trong bucket
`uri410/NovelBook_TruyenCloud` (Young chốt 2026-12-23: **giữ nguyên txt**,
không đóng DangRa hàng loạt; cùng ngày chốt **chuyển hẳn** epub sang
bucket riêng public `uri410/NovelBook_Epub`).

- Nguồn txt/info/cover: `NovelBook_TruyenCloud` như cũ.
- Đích: `NovelBook_Epub:DaXong/<Tên truyện> - <Tác giả>.epub`
  (tác giả trống: chỉ tên truyện; trùng tên: hậu tố hash folder).
- Catalog: `NovelBook_Epub:epub-catalog.json` (ở gốc bucket).
- State/progress/report: `_catalog_epub/` trong `NovelBook_Epub`.
- Epub: mimetype stored, OPF metadata, nav mục lục, cover (thiếu bìa dùng
  `KhoTruyen/_ext_index/default-cover.png`), mỗi chương 1 XHTML.
  Truyện 0 txt: bỏ qua, ghi trong report. Partial: đóng theo txt thực có.

## Chạy

Workflow `.github/workflows/epub.yml`:

- Lịch 6 giờ (phút 47 UTC, lệch pha Auto Update): mode `diff` — truyện mới
  chuyển DangRa→DaXong hoặc `downloaded` trong state Auto Update đổi
  (bù chương) thì đóng/đóng lại; không có gì mới thì chỉ gộp catalog.
- Dispatch tay: `full` (toàn bộ còn thiếu, plan đọc info.json cân shard
  theo số chương, tối đa 20 shard), `test` (folders chỉ định), `catalog`.
- Resume: dispatch lại `full`/`diff`, truyện đã xong (state + epub tồn tại)
  được bỏ qua. Shard hết ngân sách phút thì truyện còn lại để lượt sau.
- Không sửa `auto/auto_update.py`; workflow Auto Update không bị ảnh hưởng
  (concurrency group riêng `epub-build`).
