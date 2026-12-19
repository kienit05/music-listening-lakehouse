# Music Listening Lakehouse

Data pipeline biến lịch sử nghe nhạc công khai của [ListenBrainz](https://listenbrainz.org) thành mô hình sao sạch, đã được kiểm tra, rồi nạp lên BigQuery. Xử lý bằng PySpark trong Docker, chạy trên một laptop 8 GB RAM. Mỗi bước đều có kiểm tra; nếu một kiểm tra sai thì pipeline dừng ngay.

![Tổng quan](docs/overview.png)

---

## 1. Tổng quan

ListenBrainz công bố mỗi ngày một bản dump tăng dần, ghi lại mọi lượt nghe của người dùng. Dự án tải các bản dump đó và đưa qua kiến trúc medallion để trả lời các câu hỏi:

- Mỗi ngày có bao nhiêu lượt nghe, và bao nhiêu trong số đó là dữ liệu đến muộn (backfill)?
- Nghệ sĩ, bài hát nào được nghe nhiều nhất?
- Dòng nào trong dữ liệu gốc bị lỗi, và lỗi vì lý do gì?
- Con số ở BigQuery có khớp với con số ở máy local không?

**Tính năng đã làm**

- **Bronze:** JSON gốc được cắt thành nhiều part theo từng batch, không bao giờ sửa, nên mọi bước sau chạy lại được. Tải dump có kiểm tra sha256.
- **Silver:** schema khai báo rõ, sáu luật chất lượng có thứ tự; dòng lỗi vào bảng quarantine kèm lý do. Mỗi lượt nghe có `listen_id` tất định.
- **Gold:** mô hình sao gồm `fact_listens`, 6 dimension và 2 mart. Khóa được băm (người dùng băm có muối). Lượt nghe xuất hiện ở nhiều batch chỉ giữ một lần, batch sớm nhất thắng.
- **BigQuery:** xuất Gold với khóa số nguyên (xxhash64), nạp vào dataset có partition theo batch.
- **Kiểm tra chặn pipeline:** kiểm tra sai thì thoát mã 1 và không chạy tiếp. Số kỳ vọng được tính từ dữ liệu, không viết cứng trong code.
- **Điều phối:** một lệnh Python chạy 12 bước trong container, có thể chạy lại từ bước lỗi; một file `.cmd` nạp và kiểm tra BigQuery trên Windows.
- **Kiểm thử:** pytest cho các hàm biến đổi, chạy tự động bằng GitHub Actions mỗi lần push.

---

## 2. Kết quả (4 batch hằng ngày)

| Chỉ số | Giá trị |
|---|---|
| Lượt nghe trong các bản dump | 67.115.313 |
| Dòng hợp lệ ở Silver | 67.114.817 |
| Dòng bị cách ly (có lý do) | 496 |
| Lượt nghe trong `fact_listens` | 66.717.483 |
| Nghệ sĩ / bài hát / album | 1.287.537 / 6.701.200 / 3.327.153 |
| Người dùng (chỉ lưu mã băm có muối) | 41.013 |
| Kiểm tra toàn vẹn Gold | 14/14 đạt (không khóa null, không mồ côi, không trùng) |
| Kiểm tra BigQuery | 12 kiểm tra SQL, 0 vi phạm; số dòng khớp bản local ở mọi batch |

Thời gian và dung lượng từng bước nằm trong [docs/benchmarks.md](docs/benchmarks.md).

---

## 3. Công nghệ

| Thành phần | Vai trò |
|---|---|
| Python 3.11 | Tải dump, cắt Bronze, script điều phối và kiểm tra |
| PySpark (`local[3]`, driver 2 GB) | Silver, Gold, xuất dữ liệu |
| Parquet | Định dạng lưu Silver, Gold và file xuất |
| Docker | Môi trường chạy giống nhau trên mọi máy (có Java 17) |
| BigQuery (sandbox) | Kho phân tích, vùng `asia-southeast1`, fact chia partition theo `batch_id` |
| bq CLI | Nạp từng partition bằng `bq load --replace`, chạy kiểm tra SQL |
| pytest + GitHub Actions | Kiểm thử các hàm biến đổi, chạy mỗi lần push |

---

## 4. Quyết định thiết kế

- **Cách ly, không bỏ.** Dòng vi phạm luật được giữ lại cùng lý do; Silver kiểm tra `dòng vào = dòng hợp lệ + dòng cách ly`.
- **`listen_id` tất định** (băm từ người dùng, thời điểm nghe và recording) giúp phát hiện trùng giữa các batch và chạy lại không gây hại.
- **Khóa phụ thuộc cả dataset.** Luật gộp nghệ sĩ nhìn toàn bộ dữ liệu, nên khi dimension được dựng lại thì mọi partition của fact cũng phải dựng lại. Kiểm tra toàn vẹn đã bắt đúng lỗi này lần đầu nó xảy ra.
- **Riêng tư.** Người dùng chỉ xuất hiện dưới dạng mã băm có muối (`USER_SALT` không bao giờ được commit); tên người dùng thật không được xuất lên cloud.
- **Nạp lại được.** Mỗi partition của fact nạp bằng `bq load --replace`, nên nạp lại bao nhiêu lần cũng cùng kết quả.
- **Kiểm tra chặn pipeline.** Số kỳ vọng tính từ dữ liệu; kiểm tra sai thì dừng.
- **Chưa có bộ lập lịch.** Mỗi batch được chạy tay. Mỗi bước là một lệnh độc lập, nên đưa vào Airflow hay Dagster sau này khá đơn giản.

---

## 5. Cấu trúc thư mục

```
ingest/       tải dump và cắt thành Bronze
schemas/      schema khai báo của lượt nghe
transforms/   hàm thuần, có test: flatten, luật chất lượng, bỏ trùng, khóa, kiểm tra
jobs/         job Spark: silver.py và các job gold_*
scripts/      run_batch.py, xuất dữ liệu, load_bq.cmd, script kiểm tra và đo
sql/quality/  kiểm tra trên BigQuery
test/         bộ test pytest
docs/         benchmark, mô tả dữ liệu, ảnh tổng quan
```

---

## 6. Cài đặt và chạy local

Cần có: **Docker Desktop** (WSL 2, nên cấp khoảng 5 GB RAM) và **Google Cloud CLI** trên Windows cho bước BigQuery.

### Bước 1. Dựng môi trường

```bash
cp .env.example .env            # đặt USER_SALT là một chuỗi ngẫu nhiên dài
docker compose build
docker compose run --rm spark bash
```

### Bước 2. Chạy pipeline cho một batch (trong container)

Một lệnh chạy đủ các bước: tải, Bronze, Silver, Gold, kiểm tra, xuất.

```bash
python scripts/run_batch.py --date 2026-11-25
python scripts/run_batch.py --date 2026-11-25 --from silver   # chạy lại từ một bước
python scripts/run_batch.py --date 2026-11-25 --list          # chỉ liệt kê các bước
```

### Bước 3. Nạp BigQuery (trên Windows)

Trong Google Cloud SDK Shell, đứng ở thư mục gốc repo:

```bat
scripts\load_bq.cmd
```

Script nạp mọi partition fact và bảng dimension, chạy 12 kiểm tra SQL rồi đối chiếu số dòng với bản local.

### Bước 4. Chạy test (trong container)

```bash
python -m pytest
```

---

## 7. Hạn chế đã biết

- Gold được dựng lại từ toàn bộ Silver mỗi lần chạy, nên thời gian chạy tăng theo số batch.
- Dựng fact cho cả bốn batch trong một tiến trình Spark hết RAM trên máy 8 GB; khi cần, chạy từng batch bằng một tiến trình riêng.
- BigQuery sandbox không có DML, nên mỗi lần nạp là thay toàn bộ partition hoặc bảng.
- Xây dựng và đo trên laptop 8 GB (Spark `local[3]`, driver 2 GB).
- Chưa có bộ lập lịch; bảng kết quả kiểm tra chưa được lưu lịch sử.
