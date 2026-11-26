# Spark & Data Provenance Research Hub (`spark_learning`)

Không gian nghiên cứu khoa học về **Apache Spark Engine** và **Data Provenance / Debugging** theo mạch kế thừa **Titian (VLDB '16) → Spark SQL (SIGMOD '15) → PRISM (SoCC '26)**.

> **Quy chuẩn học thuật:** Mọi hoạt động nghiên cứu trong workspace tuân thủ [`GEMINI.md`](GEMINI.md) (100% peer-reviewed papers, bằng chứng trích dẫn tọa độ bài báo & mã nguồn).

---

## Cấu trúc Thư mục

| Thư mục / Tệp | Vai trò |
| :--- | :--- |
| [`RESEARCH_CATALOG.md`](RESEARCH_CATALOG.md) | Bản đồ ánh xạ tổng thể **Paper ⟷ Repo ⟷ Report**. |
| [`docs/README.md`](docs/README.md) | Chỉ mục báo cáo nghiên cứu, ghi chú đọc bài báo và hướng dẫn build/test Spark 4.1.2 (JDK 17 + `sbt`). |
| [`papers/`](papers/) | Kho bài báo khoa học peer-reviewed (PDF gốc), phân theo 4 chủ đề (`01_spark_engine`, `02_provenance_debugging`, `03_graph_processing`, `04_view_updates_datalog`). |
| [`docs/reports/`](docs/reports/) | Các báo cáo phân tích chuyên sâu & hình minh họa (`assets/`). |
| [`docs/reading_notes/`](docs/reading_notes/) | Bản dịch, đặc tả kỹ thuật và ghi chú đọc bài báo. |
| [`docs/architecture/`](docs/architecture/) | Bản đồ ánh xạ mã nguồn Spark 1.3.0 & trình minh họa tương tác Catalyst (`spark_execution_visualizer.html`). |
| [`docs/archive/`](docs/archive/) | Bản nháp và báo cáo cũ được lưu trữ đối chiếu. |
| [`scripts/`](scripts/) | Script sinh và kiểm thử Visualizer (`build_visualizer.py`, `verify_visualizer.js`). |
| [`infra/`](infra/) | Cấu hình môi trường container (`Dockerfile`, `docker-compose.yml`). |
| [`repos/`](repos/) | Mã nguồn các hệ thống nghiên cứu (Titian 4.1, PRISM, Spark 1.3.0, Spark 4.1.2, GraphFrames, ProvSQL, legacy forks — *git-ignored*). |

---

## Khởi chạy Nhanh

* **Sinh lại Visualizer Catalyst:** `python3 scripts/build_visualizer.py`
* **Chạy kiểm thử PRISM / Titian 4.1:** Xem hướng dẫn cấu hình OpenJDK 17 trong [`docs/README.md`](docs/README.md).
* **Khởi chạy môi trường Docker:** `docker compose -f infra/docker-compose.yml up -d`
