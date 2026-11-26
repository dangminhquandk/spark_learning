# BÁO CÁO TITIAN (VLDB 2016)

## Problem

* **Vấn đề:** Khi kết quả phân tích dữ liệu lớn bị sai lệch hoặc gặp lỗi, làm sao truy vết ngược (**Backward Tracing**) về đúng các dòng dữ liệu INPUT trong HDFS mà không phải quét lại hàng trăm GB
* **Painpoint:**

  * **RAMP:** Nhúng trực tiếp nhãn vào bản ghi và đẩy phả hệ ra HDFS $\rightarrow$ Ghi I/O làm nặng hệ thống, chậm gấp 2.6x – 4x.
  * **Newt:** Gửi toàn bộ metadata về cụm MySQL tập trung $\rightarrow$ Bottleneck DB, **sập hoàn toàn ở ~ 80GB**.
* **Giải pháp:** Sử dụng kiến trúc **Tách giữa data và lineage (Decoupled)**:

  * Dữ liệu chạy nguyên bản trên pipeline tính toán (không bị phình to).
  * Phả hệ chỉ được ghi nhận tại các ranh giới Shuffle, nén bằng `RoaringBitmap`, lưu phân tán xuống tại `BlockManager` cục bộ.
  * **Kết quả:** Overhead $< 30\%$, truy vết ngược ~ ms
  * ![1793518265562](image/Titian_VLDB2016_Executive_Brief/1793518265562.png)

```scala
val lc = new LineageContext(new SparkContext(...))
lc.setCaptureLineage(true) // Kích hoạt tapJob() tự động cấy các TapLRDD

// -----------------------------------------------------------------------------------------
//  Khởi tạo Input RDD: Bắt Byte Offset HDFS vào bộ đệm, sinh ID nguồn
val file = lc.textFile("hdfs://data.txt", 2) 
// ──► Tạo TapHadoopLRDD (thay cho HadoopRDD gốc)

val words = file.flatMap(line => line.split(" ")) 
// ──► Tạo FlatMappedRDD: lan truyền `currentInputId` trên RAM Executor 

//  Phép biến đổi (word, 1): Đóng gói cặp Key-Value
val pairs = words.map(word => (word, 1)) 
// ──► Tạo MappedRDD: Tiếp tục giữ `currentInputId` trên luồng CPU

// Điểm chặn trước Shuffle: Đóng gói ID phả hệ vào bản ghi
// ──► Titian tự động chèn TapLRDD (Trước) vào cuối Stage 1:
//     Gán ID mới cho từng cặp (word, 1), lưu ánh xạ vào buffer và bọc ID để cõng qua mạng

// -----------------------------------------------------------------------------------------
// Giai đoạn Shuffle: Dữ liệu qua ExternalSorter (Sort/Merge, Spill Disk)
//    và bay qua mạng (Netty) sang Executor 2 để gộp giá trị theo Key
val counts = pairs.reduceByKey(_ + _) 
// ──► Tạo ShuffledLRDD (thay ShuffledRDD gốc) kết hợp TapLRDD (Sau) để tách lấy ID phả hệ

// Action:
val output = counts.collectWithId() 
// ──► Trả về kết quả tại Driver: Array[((word, count), finalId)]

// -----------------------------------------------------------------------------------------
// BACKWARD TRACING (TỪ CUỐI STAGE 2 VỀ ĐẦU STAGE 1):
// -----------------------------------------------------------------------------------------
counts.getLineage()
      .filter(_ == targetId)  // Lọc đúng ID tại TapLRDD (Sau)
      .goBack()               // Lần ngược qua Shuffle về TapLRDD (Trước)
      .goBack()               // Lần ngược về TapHadoopLRDD lấy Byte Offset
      .show()
```

![Act 2: Minh họa kiến trúc trong 1 Stage & Bộ nhớ Worker RAM](<images/Screenshot 2026-11-01 at 14.15.40.png>)

### 1. Trong 1 stage

* **Cơ chế duyệt DAG:** [`LineageContext.tapJob()`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/legacy/titian-2015-legacy/lineage/src/main/scala/org/apache/spark/lineage/LineageContext.scala#L223-L269>) duyệt DAG nhưng **hoàn toàn bỏ qua các toán tử Narrow (map, filter)** — không cắm Tap ở giữa.

```scala
// lineage/src/main/scala/org/apache/spark/lineage/LineageContext.scala (Dòng 238-257)
dep match {
  case shufDep: ShuffleDependency[_, _, _] => // Cắm Tap trước Shuffle
    shufDep.rdd.setTap(rdd.tapLeft())
    deps += shufDep.tapDependency(shufDep.rdd.getTap.get)

  case narDep: OneToOneDependency[_] =>       // Cắm Tap sau Shuffle
    if(narDep.rdd.dependencies.nonEmpty && narDep.rdd.dependencies.count(_.isInstanceOf[ShuffleDependency[_, _, _]]) > 0) {
      deps += narDep.tapDependency(narDep.rdd.tapRight())
    }

  case _ => // Toàn bộ toán tử Narrow (map, filter, flatMap): BỎ QUA, KHÔNG CẮM TAP!
}
```

* **Đầu vào đọc HDFS:** [`TapHadoopLRDD.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/legacy/titian-2015-legacy/lineage/src/main/scala/org/apache/spark/lineage/rdd/TapHadoopLRDD.scala#L42-L46>) bắt Byte Offset vật lý thay vì lưu text:

```scala
// lineage/src/main/scala/org/apache/spark/lineage/rdd/TapHadoopLRDD.scala (Dòng 42-46)
override def tap(record: (K, V)) = {
  tContext.currentInputId = newRecordId // Gán ID nguồn vào TaskContext
  buffer.put(record._1.asInstanceOf[LongWritable].get, nextRecord) // Bắt Byte Offset HDFS
  record
}
```

* **Nguyên tắc:** Dữ liệu đi qua pipeline xử lý bình thường (`HDFS 0B -> flatMap -> map -> ("spark", 1)`), trong khi phả hệ được "truyền" qua `currentInputId` và chỉ cấp ID mới ở `TapLRDD (isLast)` trước khi vào Shuffle.

```scala
// core/src/main/scala/org/apache/spark/TaskContextImpl.scala (Dòng 61-65)
/** ******** Matteo ******** */
@transient var currentInputId: Int = -1 // Biến int truyền ID trên RAM luồng CPU
```

```scala
// lineage/src/main/scala/org/apache/spark/lineage/rdd/TapLRDD.scala (Dòng 76, 112-127)
firstParent[T].iterator(split, context).map(tap) // Móc vào Iterator của RDD cha

def tap(record: T) = {
  val id = newRecordId()
  buffer.put(PackIntIntoLong(splitId, id), tContext.currentInputId) // Ghi phả hệ vào buffer
  if(isLast) {
    (record, PackIntIntoLong(splitId, id)).asInstanceOf[T] // Cuối stage: cõng ID qua Shuffle
  } else {
    record // Trong stage: trả record nguyên bản
  }
}
```

### 2. Khi Shuffle

* **Vấn đề với Wide transformation:** Khi `reduceByKey` hay `groupBy`, rất nhiều ID nguồn dồn về 1 bản ghi đích $\rightarrow$ Tràn RAM nếu lưu bằng mảng
* **Giải pháp:** Tích hợp [`Int2RoaringBitMapOpenHashMap.java`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/legacy/titian-2015-legacy/lineage/src/main/java/org/apache/spark/lineage/Int2RoaringBitMapOpenHashMap.java>) để nén tập ID dạng Bitmap. Giảm kích thước lưu trữ **10x – 50x**

---

## 3. SO SÁNH 3 BIẾN THỂ KIẾN TRÚC (SECTION 4.7)

| Tiêu chí | **Titian-D (Distributed)** *(Lựa chọn tối ưu)* | **Titian-P (Propagation)** *(e.g: RAMP)* | **Titian-C (Centralized)** *(e.g: Newt)* |
| :------------------------------- | :--------------------------------------------------------- | :------------------------------------------------ | :----------------------------------------------- |
| **Vị trí lưu phả hệ** | `BlockManager` phân tán tại Worker | Nhúng trực tiếp vào bản ghi dữ liệu | CSDL bên ngoài (MySQL cluster) |
| **Cost** | **$< 30\%$**  | $200\% - 400\%$ | Nút thắt tại DB |
| **Giới hạn quy mô** | > 500 GB | Dễ tràn RAM (OOM) ở dữ liệu lớn | **Sập ~ 80 GB** |
| **Thời gian truy vết** | ~ vài ms - 18s | Tức thì | Chậm do I/O và độ trễ mạng DB |

---

## 4. Câu hỏi

### CÂU HỎI 1: "Tuyên bố Overhead < 30% của nhóm tác giả có đúng không?"

$\rightarrow$ **ĐÚNG VÀ HỢP LÝ VỀ MẶT LÝ THUYẾT.**

* **Giải thích**

  1. **Toán tử Narrow (Map, Filter):** Không chèn Tap, chỉ tốn 1 phép gán biến nguyên `currentInputId` trên CPU cache $\rightarrow$ Phụ phí chỉ **2% – 5%**.
  2. **Toán tử Shuffle:** Chỉ tốn thêm 8 bytes (`Long` ID) cho mỗi cặp key-value qua mạng $\rightarrow$ Phụ phí **15% – 25%**.
  3. **Lưu trữ phả hệ:** Luồng nền (background thread) đẩy nhị phân vào `BlockManager` lúc CPU đang đợi mạng $\rightarrow$ Không chặn luồng tính toán.

  * **Tổng phụ phí:** Nằm hoàn toàn trong khoảng **$15\% - 30\%$**.

---

### CÂU HỎI 2: Thay thế GraphX bằng GraphFrames trên Titian?

$\rightarrow$ **KHÔNG THỂ VỚI TITIAN 2016**

* **Nguyên nhân: Sự dịch chuyển mô hình tính toán từ Spark 1.x sang Spark 2.x+:**
* **Kết luận:**

  1. GraphFrames chạy trên **DataFrame & Catalyst Optimizer**, không chạy trên RDD thô như GraphX.
  2. Titian can thiệp **sâu vào tầng RDD vật lý**. Toàn bộ cơ chế `TapLRDD` dựa vào chèn vào hàm `iterator.next()`
  3. Khi Catalyst biên dịch Stage thành một vòng `while` mã máy duy nhất, "**ranh giới" RDD hoàn toàn biến mất**
  4. Để hỗ trợ GraphFrames, bắt buộc phải can thiệp ở **tầng Catalyst Physical Plan**

---

### CÂU HỎI 3: Bản chất lỗi Titian truy vết là gì? Khi runtime bị lỗi có dừng lại để truy vết được không?

$\rightarrow$ **TRẢ LỜI:**

1. **Bản chất lỗi:** Titian bắt lỗi **Ngữ nghĩa / Dữ liệu bẩn (Semantic / Data Bugs)** — tức Job chạy thành công hoàn tất nhưng kết quả đầu ra sai lệch (doanh thu âm, tuổi = 999)
2. **Khi runtime bị crash có dừng lại được ko? -> KHÔNG ĐƯỢC.**
   * Titian chạy theo cơ chế **Phân tích hậu nghiệm**: Phả hệ tạm lưu trên RAM buffer của Task; chỉ khi Task chạy xong thành công thì `LineageManager` mới flush xuống `BlockManager`.
   * Nếu gặp Exception làm crash Task giữa chừng, JVM Task chết và toàn bộ buffer phả hệ trên RAM **bị xóa sạch**.
3. **Mở rộng:** Chính vì nhược điểm này, nhóm tác giả cho ra **BigDebug (ICSE 2016)**, bổ sung cơ chế *Simulated Breakpoint* (dừng mô phỏng) và *Crash-inducing Record Localization* (khoanh vùng bản ghi gây sập ngay ở thời điểm runtime).

---

## 5. Code

| Chức năng cốt lõi | repo | Vị trí |
| :------------------------------ | :---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :---------------------------------------------------------------------------- |
| **Duyệt DAG cắm Tap** | [`lineage/src/main/scala/org/apache/spark/lineage/LineageContext.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/legacy/titian-2015-legacy/lineage/src/main/scala/org/apache/spark/lineage/LineageContext.scala#L223-L269>) | Dòng 238–257 (`dep match`: Shuffle thì cắm, Narrow thì bỏ qua) |
| **Chặn bắt & Cõng ID** | [`lineage/src/main/scala/org/apache/spark/lineage/rdd/TapLRDD.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/legacy/titian-2015-legacy/lineage/src/main/scala/org/apache/spark/lineage/rdd/TapLRDD.scala#L65-L127>) | Dòng 65–79 (`compute`), Dòng 112–127 (`tap`: `isLast` thì bọc ID) |
| **Byte Offset HDFS** | [`lineage/src/main/scala/org/apache/spark/lineage/rdd/TapHadoopLRDD.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/legacy/titian-2015-legacy/lineage/src/main/scala/org/apache/spark/lineage/rdd/TapHadoopLRDD.scala#L42-L46>) | Dòng 42–46 (`record._1.asInstanceOf[LongWritable].get`) |
| **Biến luồng nội bộ** | [`core/src/main/scala/org/apache/spark/TaskContextImpl.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/legacy/titian-2015-legacy/core/src/main/scala/org/apache/spark/TaskContextImpl.scala#L61-L65>) | Dòng 61–65 (`// Matteo: @transient var currentInputId: Int = -1`) |
| **Nén RoaringBitmap** | [`lineage/src/main/java/org/apache/spark/lineage/Int2RoaringBitMapOpenHashMap.java`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/legacy/titian-2015-legacy/lineage/src/main/java/org/apache/spark/lineage/Int2RoaringBitMapOpenHashMap.java>) | Toàn bộ tệp nén tập ID nguồn chống OOM |
