# Tool AUTO cập nhật kho truyện NovelBook

Tool tự động giữ kho truyện trong bucket Hugging Face
`uri410/NovelBook_TruyenCloud` luôn mới, chạy hoàn toàn trên GitHub
Actions của repo này (Young chốt 2026-12-18: xoá hết tool tải ở nơi
khác, chỉ giữ tool AUTO trên GitHub).

## Lịch chạy

- Tự động **mỗi 6 giờ**: cron `17 */6 * * *` (UTC) = 07:17, 13:17,
  19:17, 01:17 giờ Việt Nam. Workflow: `.github/workflows/auto-update.yml`.
- Chống chạy chồng bằng concurrency group `auto-update` (lượt sau xếp
  hàng chờ, không huỷ lượt đang chạy). Timeout job 350 phút.
- **Tắt schedule**: tab Actions → Auto Update → nút `···` → *Disable
  workflow*, hoặc xoá khối `schedule:` trong file workflow. Bật lại
  bằng *Enable workflow*.

## Mỗi lượt tool làm gì

1. **Quét catalog 4 nguồn** (metadata: tên, tác giả, trạng thái, số
   chương mới nhất), nhịp chậm + circuit-breaker khi gặp HTTP 429/403:
   - Tàng Thư Viện `tangthuvien.org` qua extension vBook "Tàng Thư Viện
     (ORG)" (`tangthuvien.py` + `vbook_engine.py` + `ext/` + `assets/`
     ở gốc repo), cả Hoàn Thành lẫn Đang Ra.
   - MTC `api.mottruyen.com` (toàn bộ + tập Đang Ra/Hoàn Thành).
   - AppTruyenPro `apptruyenchu.app` (danh sách + tập Hoàn Thành).
   - TruyệnCV.io qua WP REST (dùng `modified` làm tín hiệu chương mới).
   Nguồn nào lỗi (429/403/parse/số lượng bất thường) thì bị bỏ qua
   trong lượt đó, các nguồn còn lại vẫn chạy; tool không suy diễn
   truyện của nguồn lỗi đã bị xoá.
2. **Đối chiếu state** `_catalog_auto/state.json.gz` trong bucket
   (key = tên truyện chuẩn hoá bỏ dấu/case/dấu câu; lưu folder, mode
   DaXong/DangRa, nguồn, số chương đã biết, chương skipped, banned…)
   với listing folder thật `KhoTruyen/DaXong|DangRa`. Lần đầu chưa có
   state, tool tự dựng từ listing + progress cũ của các fleet trước
   (`_catalog_3kho`, `_catalog_tangthuvien*`); truyện chưa rõ số chương
   được bổ sung dần bằng `info.json` (tối đa 1.000 truyện/lượt).
   Trước mỗi lần ghi state, bản cũ được copy sang
   `_catalog_auto/state-prev.json.gz`.
3. **Xử lý** theo thứ tự ưu tiên: việc tồn đọng lượt trước → chuyển
   trạng thái → truyện Đang Ra có chương mới → truyện mới → truyện
   Hoàn Thành có chương mới → kiểm tra toc xoay vòng (truyện không có
   tín hiệu số chương, tối đa 300/lượt):
   - Truyện mới: tải toàn bộ vào `DangRa`/`DaXong` theo trạng thái nguồn.
   - Có chương mới: tải bù chương thiếu theo số thứ tự, **không ghi đè**
     chương đã có, cập nhật `info.json`.
   - Đang Ra → nguồn báo Hoàn Thành: tải nốt rồi chuyển folder sang
     `DaXong` (copy server-side theo xet_hash, verify đếm file trước/
     sau mới xoá bản cũ). Hoàn Thành → Đang Ra trở lại: chuyển về
     `DangRa`. Trạng thái "tạm dừng/hiatus" không gây chuyển folder.
   - Format truyện giữ nguyên: `info.json` (`title, author,
     description, status, cover, total_chapters, chapters[]`),
     `cover.png`, `NNNN - <tên chương>.txt` nội dung thuần.
4. **Giới hạn mỗi lượt** (inputs của workflow, mặc định
   `max_stories=2000`, `max_chapters=100000`, `max_minutes=330`): phần
   còn lại lưu vào `state.pending` để lượt sau làm tiếp, không chạy
   vô hạn. Một truyện đơn lẻ dài hơn ngân sách chương vẫn được xử lý
   (tránh kẹt vĩnh viễn) nhưng vẫn bị chặn bởi `max_minutes`, phần dở
   dang resume ở lượt sau nhờ chương đã có trong folder.
5. **Báo cáo** mỗi lượt: `_catalog_auto/reports/<timestamp>.json` và
   `_catalog_auto/reports/latest.json` (truyện mới, chương mới, chuyển
   folder, xoá VIP, banned, lỗi từng nguồn, bucket delta) + tóm tắt
   trong log của job.

## Quy tắc bắt buộc

- **Chương khoá/VIP/coin/login: không bypass** (không token/cookie
  người khác). Truyện đã có trong kho mà nguồn của nó xuất hiện chương
  khoá → **xoá toàn bộ folder truyện khỏi bucket** và **banned vĩnh
  viễn theo key**, không tải lại. Truyện mới: nguồn bị khoá bị banned
  theo key+nguồn và tool thử nguồn ứng viên tiếp theo; nếu mọi nguồn
  đều khoá thì banned key và không tải gì cả.
- **Chương trống/ảnh/placeholder**: ghi `skipped` trong state, truyện
  partial vẫn giữ; chương skipped được thử lại sau 30 ngày.
- **Trùng tên chuẩn hoá chỉ giữ 1 bản**, ưu tiên bản dịch đúng
  AppTruyenPro > TruyệnCV.io > Tàng Thư Viện > MTC (convert); trong
  cùng một nguồn lấy bản nhiều chương nhất. Truyện đã có trong kho giữ
  nguồn cũ để tránh lệch đánh số chương, trừ khi nguồn cũ biến mất
  khỏi catalog. Folder trùng tên có sẵn không bao giờ bị ghi đè/xoá tự
  động — tool chỉ báo cáo (`duplicate_keys`, `collisions`).
- Folder bị xoá tay khỏi bucket được đánh dấu `gone` và không tự tải
  lại (muốn khôi phục thì sửa state). Muốn gỡ banned: sửa
  `_catalog_auto/state.json.gz` (xoá entry hoặc đặt `banned=false`,
  xoá `banned_sources`) rồi upload lại.

## Catalog truyện (catalog.json / catalog-lite.json)

Sau mỗi lượt Auto Update **thành công**, workflow **Regen Catalog**
(`.github/workflows/regen-catalog.yml`, trigger `workflow_run`, Young
chốt 2026-12-26) tự tạo lại `KhoTruyen/catalog.json` và
`KhoTruyen/catalog-lite.json` trên bucket để catalog web không bị cũ
dần. Script `auto/regen_catalog.py` merge tăng dần: giữ
title/author/description của truyện đã có trong catalog, cập nhật
status/total_chapters/path/cover theo state (kể cả truyện chuyển
DangRa↔DaXong), chỉ tải `info.json` cho truyện mới, bỏ truyện
banned/gone/không còn trong state; schema giữ nguyên bản cũ
(catalog-lite = catalog bỏ `description`). Lỗi tải catalog/state,
info.json truyện mới lỗi > 5%, tổng hụt > 2% hoặc bỏ > 500 truyện cũ
thì abort không upload, giữ nguyên catalog cũ. Chạy tay: tab
**Actions → Regen Catalog → Run workflow** (có `dry_run` để kiểm tra
trước, không upload). Workflow này không chặn/không làm chậm Auto
Update; concurrency group `regen-catalog` chống chạy chồng.

## Chạy tay

Tab **Actions → Auto Update → Run workflow**, chọn:

- `max_stories` / `max_chapters` / `max_minutes`: giới hạn của lượt.
- `dry_run=true`: chỉ quét catalog + lập kế hoạch (ghi state/báo cáo,
  không tải/xoá/chuyển truyện) để kiểm tra trước.
- `sources`: giới hạn nguồn quét, ví dụ chỉ `mtc,truyencv`.
- `rebuild_state=true`: dựng lại state từ listing folder + progress cũ (bảo trì, dùng khi state lệch folder thật).

Chạy local (cần token ghi bucket):

```bash
pip install -r auto/requirements.txt
HF_TOKEN=<token> python auto/auto_update.py --dry-run --max-stories 5
HF_TOKEN=<token> python auto/auto_update.py --max-stories 20 --max-chapters 2000
```

## Secret cần có

- **`HF_TOKEN`**: token Hugging Face có quyền ghi bucket
  `uri410/NovelBook_TruyenCloud` (repo → Settings → Secrets and
  variables → Actions). Đã có sẵn trong repo, không cần tạo thêm.

## Cấu trúc code

| Đường dẫn | Vai trò |
|---|---|
| `auto/auto_update.py` | Tool AUTO (quét catalog, state, xử lý, báo cáo) |
| `auto/regen_catalog.py` | Tạo lại catalog.json/catalog-lite.json sau mỗi lượt AUTO |
| `auto/requirements.txt` | Thư viện Python |
| `.github/workflows/auto-update.yml` | Lịch 6 giờ + chạy tay |
| `.github/workflows/regen-catalog.yml` | Regen catalog sau Auto Update + chạy tay |
| `tangthuvien.py`, `vbook_engine.py`, `ext/`, `assets/` | Adapter Tàng Thư Viện qua extension vBook (giữ lại cho tool AUTO) |
| `download3kho/download3kho.py` | Adapter MTC/AppTruyenPro/TruyệnCV.io (giữ lại cho tool AUTO) |

Workflow tải hàng loạt cũ (`download-tangthuvien.yml`,
`download-3kho.yml`), các CLI tải một lần và `plan.json.gz` đã bị xoá
ngày 2026-12-18 khi chuyển sang tool AUTO; secret `HF_TOKEN` được giữ
nguyên.
