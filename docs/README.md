# Tài liệu Nghiên cứu & Hướng dẫn Build/Test (`spark_learning`)

## 1. Bản đồ Tài liệu Chuẩn (Source of Truth)

### `docs/reports/` — Báo cáo nghiên cứu chính thức
- **Titian (VLDB 2016):**
  - [báo cáo.md](reports/báo%20cáo.md) (kèm [báo cáo.pdf](reports/báo%20cáo.pdf)) — Tóm tắt điều hành, trả lời câu hỏi về GraphFrames và đối chiếu mã nguồn Titian.
  - [Titian_VLDB2016_Research_Report.md](reports/Titian_VLDB2016_Research_Report.md) — Báo cáo kỹ thuật đầy đủ về Titian 2015/2016.
- **Spark SQL (SIGMOD 2015) & Tiến hóa tới Spark 4:**
  - [SPARK_DEEP_RESEARCH_REPORT.md](reports/SPARK_DEEP_RESEARCH_REPORT.md) — Tổng hợp & phản biện tiến hóa Spark (NSDI '12 → SIGMOD '15 → Spark 4.0.4).
  - [spark_sql_dataframe_vs_rdd_and_titian_lineage.md](reports/spark_sql_dataframe_vs_rdd_and_titian_lineage.md) — Phân tích DataFrame vs. RDD và nút thắt mang Titian sang Catalyst.

### `docs/architecture/` — Bản đồ mã nguồn & Công cụ trực quan
- [SparkSQL_Codebase_Mapping.md](architecture/SparkSQL_Codebase_Mapping.md) — Ánh xạ 1-1 bài báo SIGMOD '15 sang `repos/spark-1.3.0/`.
- [spark_execution_visualizer.html](architecture/spark_execution_visualizer.html) — Trình minh họa tương tác các pha biên dịch Spark SQL / Catalyst (tạo bởi `../build_visualizer.py`).

### `docs/archive/` — Bản nháp & tài liệu cũ đã thay thế
- [SparkSQL_SIGMOD2015_Research_Report.md](archive/SparkSQL_SIGMOD2015_Research_Report.md) — Bản báo cáo Spark SQL cũ (đã được cập nhật/thay thế bởi `SPARK_DEEP_RESEARCH_REPORT.md`).
- [TITIAN_to_PRISM_draft.txt](archive/TITIAN_to_PRISM_draft.txt) — Bản nháp cũ từng nằm untracked trong `repos/prism-spark-provenance/`.

---

## 2. Môi trường Build & Kiểm thử Spark 4.1.2 (`PRISM` & `Titian 4.1`)

> **Lưu ý quan trọng về JDK trên máy:** Homebrew cài `sbt` đi kèm OpenJDK 27, nhưng Spark 4.1.2 gặp lỗi runtime (`ClassNotFoundException: jdk.internal.ref.Cleaner`) nếu chạy bằng Java 27. Luôn chỉ định **OpenJDK 17** qua `-java-home` / `JAVA_HOME`.

```bash
export JAVA_HOME="/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
```

### Chạy test `PRISM` (`repos/prism-spark-provenance`)
```bash
cd repos/prism-spark-provenance
sbt -batch -java-home "$JAVA_HOME" "testOnly org.apache.spark.sql.lineage.SQLLineageSuite"
```
- **Các SQL suites khác hiện có:** `SQLLineageOpsSuite`, `SQLLineageCoverageSuite`, `SQLLineageHolisticSuite`, `SQLLineageLimitUnionSuite`, `SQLLineageNestedSuite`, `SQLLineagePruneSuite`.

### Chạy test `Titian 4.1` (`repos/titian-spark-provenance`)
```bash
cd repos/titian-spark-provenance
sbt -batch -java-home "$JAVA_HOME" "testOnly org.apache.spark.sql.lineage.SQLLineageSuite"
```

### Lưu ý về Local-Cluster Tests (`ClusterLineageSuite`)
- Các suite đơn máy (`SQLLineage*`, `LineageSuite`, `BigSift*`) tự kéo artifact Spark `4.1.2` qua `sbt`/Coursier và chạy trực tiếp không cần cài thêm Spark tarball.
- Riêng `ClusterLineageSuite` (khởi chạy JVM executor qua Spark launcher) cần một bản phân phối nhị phân Spark `4.1.2` đầy đủ tại biến môi trường `SPARK_HOME` (trên `titian-spark-provenance`, `build.sbt` trỏ mặc định vào `tools/spark-4.1.2-bin-hadoop3`).
