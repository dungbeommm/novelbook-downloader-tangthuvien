# download3kho — tải 3 kho MTC + AppTruyenPro + TruyệnCV.io

Young chốt 2026-12-18: tải cả 3 kho, bỏ qua trùng tên với kho đã có.
Plan 29.189 truyện / ~9,83 triệu chương ước tính (`plan.json.gz`, seed
lên bucket `_catalog_3kho/stories.json`). Phân lát 40 greedy
bin-packing theo chapters_est: GitHub Actions lát 0..19 (workflow
`download-3kho.yml`), HF Space 20..39. Đích bucket
`uri410/NovelBook_TruyenCloud`: `KhoTruyen/DaXong|DangRa/<tên truyện>/`
info.json + cover.png + `NNNN - <chương>.txt`. Chương khoá/VIP/coin
bỏ qua ghi skipped, không bypass. Progress:
`_catalog_3kho/actions/progress-shard<K>of40.json`,
`_catalog_3kho/space<N>/progress-shard<K>of40.json`. Dispatch lại là
resume (bỏ qua chương đã có).
