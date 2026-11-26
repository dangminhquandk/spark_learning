# BÁO CÁO NGHIÊN CỨU HỆ THỐNG: BẢN CHẤT HOẠT ĐỘNG CỦA DATAFRAME VS. RDD VÀ NÚT THẮT CỐT TỬ KHI TÍCH HỢP PHẢ HỆ DỮ LIỆU TITIAN TRÊN SPARK ENGINE

> **Người thực hiện:** Đặng Minh Quân**Giảng viên hướng dẫn:** TS. Trần Văn Đặng**Không gian nghiên cứu:** `spark_learning`**Tài liệu tham chiếu học thuật:**
>
> 1. *Spark SQL: Relational Data Processing in Spark* (ACM SIGMOD 2015, Michael Armbrust et al.) — [`SparkSQL_SIGMOD2015_RelationalDataProcessing.pdf`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/papers/01_spark_engine/SparkSQL_SIGMOD2015_RelationalDataProcessing.pdf>)
> 2. *Titian: Data Provenance Support in Large-Scale Distributed Systems* (VLDB 2016, Matteo Interlandi et al.) — [`Titian_VLDB2016_DataProvenanceSpark.pdf`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/papers/02_provenance_debugging/Titian_VLDB2016_DataProvenanceSpark.pdf>)
> 3. **Mã nguồn hệ thống đối chiếu trực tiếp:**
>    - Apache Spark v1.3.0: [`repos/spark-1.3.0/`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/>)
>    - Titian Provenance Engine: [`repos/titian-spark-provenance/`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/titian-spark-provenance/>)

---

## TÓM TẮT ĐIỀU HÀNH & TRỰC GIÁC CỐT LÕI (BLUF - BOTTOM LINE UP FRONT)

### 1. Trực giác Câu hỏi 1: DataFrame khác RDD thế nào dưới góc nhìn Spark Engine?

Dưới góc nhìn của tầng nhân động cơ (Spark Engine Internal), **DataFrame hoàn toàn KHÔNG PHẢI là một tập hợp dữ liệu chứa các đối tượng Java/Scala như RDD**.

- **RDD (`RDD[T]`)** là một **Hộp đen hàm ẩn (Opaque Black-box)**: Dữ liệu là các đối tượng JVM tùy ý nằm rải rác trên bộ nhớ Heap; các phép biến đổi (`map`, `filter`) là các con trỏ hàm ẩn danh (`Function1`) mà Spark Core không thể "nhìn" thấy cấu trúc bên trong. Do đó, Spark Core hoàn toàn bất lực trong việc tối ưu hóa đại số, buộc phải thực thi tuần tự theo mô hình Volcano Iterator truyền thống với chi phí cấp phát đối tượng và rác JVM (GC churn) cực lớn.
- **DataFrame** là một **Lời khai báo ý định tính toán (Declarative Intent)**: Bản chất DataFrame là một lớp vỏ mỏng bọc quanh một **Cây cú pháp trừu tượng kế hoạch logic (`LogicalPlan AST`)** có kèm **Lược đồ quan hệ tường minh (`StructType` Schema)**. Spark SQL không bao giờ thực thi trực tiếp mã của người dùng; nó hoạt động như một **Trình biên dịch truy vấn quan hệ phân tán (Relational Query Compiler)** dựa trên nền tảng **Catalyst Optimizer**. Toàn bộ pipeline tính toán được biến đổi qua 4 pha (Analysis, Logical Optimization, Physical Planning, Runtime Codegen), biến các phép tính logic thành mã bytecode Java tối ưu thực thi trên các mảng byte nhị phân tái sử dụng (`MutableRow`).

```
                    ┌────────────────────────────────────────────────────────┐
                    │      HAI THẾ GIỚI TÍNH TOÁN DƯỚI LÕI SPARK ENGINE      │
                    └──────────────────────────┬─────────────────────────────┘
                                               │
               ┌───────────────────────────────┴───────────────────────────────┐
               ▼                                                               ▼
     【 THẾ GIỚI RDD (SPARK CORE) 】                                 【 THẾ GIỚI DATAFRAME (SPARK SQL) 】
  • Trừu tượng: Tập hợp đối tượng JVM `RDD[T]`.                   • Trừu tượng: Cây AST Kế hoạch Logic `LogicalPlan`.
  • Kiểu dữ liệu: Opaque Object (Hộp đen đối với Engine).         • Kiểu dữ liệu: Relational Schema (`StructType`, `Row`).
  • Đánh giá: Pure Lazy (Trì hoãn tuyệt đối đến Action).          • Đánh giá: Eager Analysis (Fail-fast) + Lazy Execution.
  • Tối ưu: KHÔNG CÓ (Lập trình viên tối ưu thủ công).            • Tối ưu: Tự động toàn diện qua Catalyst RBO / CBO.
  • Vận hành: Volcano Iterator `next()` (Hàng triệu hàm ảo).      • Vận hành: Quasiquotes Codegen + Reusable `MutableRow`.
  • Bộ nhớ: Cấp phát vô tội vạ trên Heap -> GC Churn.             • Bộ nhớ: In-place Mutation (Zero-allocation / Partition).
```

### 2. Trực giác Câu hỏi 2: Có thể vay mượn ý tưởng phả hệ của Titian cho DataFrame không? Nút thắt cốt tử ở đâu?

- **Khẳng định:** **HOÀN TOÀN CÓ THỂ VAY MƯỢN TRIẾT LÝ HỌC THUẬT, NHƯNG TUYỆT ĐỐI KHÔNG THỂ BÊ NGUYÊN XI KỸ THUẬT THI CÔNG Ở TẦNG RDD CỦA TITIAN SANG CHO DATAFRAME.**
- **Tại sao?** Titian (VLDB 2016) được thiết kế bằng cách can thiệp ký sinh vào mô hình bộ nhớ JVM Heap và các lời gọi hàm ảo của `RDD.iterator()` trong Spark 1.2.1. Khi bước sang thế giới DataFrame của Spark SQL, **5 nút thắt kiến trúc cốt tử** xuất hiện:
  1. **Catalyst Rule Rewriting & Boundary Dissolution:** Các luật RBO (Pushdown, Pruning, CombineFilters) xóa nhòa ranh giới toán tử logic. Nếu bọc RDD sau biên dịch thì không thể ánh xạ ngược về mã lệnh DataFrame gốc; nếu chèn Tap ở tầng Kế hoạch Logic thì làm tắc nghẽn và sai lệch các quy tắc tối ưu hóa đại số quan hệ.
  2. **Reusable Row Memory Conflict:** DataFrame tái sử dụng duy nhất một đối tượng `GenericMutableRow` trên mỗi partition để triệt tiêu GC. Kỹ thuật lưu vết của Titian buộc phải giữ dữ liệu dòng, nếu làm vậy buộc phải gọi `Row.copy()` (cấp phát Heap mới), đập tan hoàn toàn ưu thế hiệu năng cốt tử của Spark SQL.
  3. **Runtime Codegen Bypass:** Quasiquotes biên dịch biểu thức thẳng ra Java Bytecode nguyên khối, triệt tiêu vòng lặp thông dịch hàm ảo, khiến các proxy Iterator bên ngoài của Titian không còn chỗ đứng.
  4. **Filter Pushdown & Storage Index Decoupling:** Bộ lọc bị đẩy xuống tận định dạng cột Parquet/ORC hoặc JDBC, làm thất thoát hàng triệu dòng ngay tại đĩa. Bộ đếm dòng tuần tự `newRecordId()` của Titian bị lệch pha hoàn toàn so với thứ tự dữ liệu ban đầu.
  5. **Quan hệ N-N phức tạp của Đại số Quan hệ:** Các phép toán Join phức tạp (Outer Join sinh dòng NULL ảo), Gom nhóm tổng hợp (`AVG`, `SUM`), Cửa sổ (Windowing) tạo ra sự phụ thuộc nhiều-nhiều mà cơ chế ánh xạ `currentInputId` cục bộ của Titian bất lực.
- **Lời giải kiến trúc:** Muốn vay mượn Titian cho DataFrame, bắt buộc phải thực hiện một cuộc di cư kiến trúc: **Từ "RDD Iterator Proxy" nâng cấp thành "Catalyst-Aware Lineage"** — nhúng toán tử Tap vào Cây cú pháp trừu tượng vật lý (`SparkPlan`) thông qua một Catalyst Rule tùy biến chạy sau pha tối ưu hóa logic, đồng thời tích hợp trực tiếp vào tầng sinh mã bytecode Runtime Codegen.

---

## PHẦN 1: GIẢI PHÃU CÂU HỎI 1 — DATAFRAME HOẠT ĐỘNG KHÁC THẾ NÀO SO VỚI RDD DƯỚI GÓC NHÌN CỦA SPARK ENGINE?

Dưới góc nhìn của tầng nhân thực thi (Engine internals), sự khác biệt giữa DataFrame và RDD không chỉ dừng lại ở cú pháp viết code thuận tiện hơn, mà là một **sự chuyển dịch mô hình điện toán toàn diện (Paradigm Shift)** qua 4 trục kiến trúc:

```mermaid
flowchart TD
    subgraph Axis1["Trục 1: Mô Hình Biểu Diễn Dữ Liệu"]
        RDD_Data["RDD: Opaque Java Objects<br/>(Hộp đen JVM, không biết kiểu cột)"]
        DF_Data["DataFrame: Relational Schema & AST<br/>(StructType, Expression Trees)"]
    end

    subgraph Axis2["Trục 2: Cơ Chế Đánh Giá Kế Hoạch"]
        RDD_Eval["RDD: Pure Lazy Evaluation<br/>(Im lặng tuyệt đối cho đến khi Action)"]
        DF_Eval["DataFrame: Eager Analysis + Lazy Execution<br/>(Fail-fast tại Driver, trì hoãn chạy)"]
    end

    subgraph Axis3["Trục 3: Mô Hình Tối Ưu Hóa"]
        RDD_Opt["RDD: Dumb Execution Engine<br/>(Lập trình viên tự gánh vác tối ưu)"]
        DF_Opt["DataFrame: Catalyst Compiler (RBO / CBO)<br/>(Pushdown, Pruning, Fixed-Point convergence)"]
    end

    subgraph Axis4["Trục 4: Quản Trị Bộ Nhớ & Thực Thi"]
        RDD_Mem["RDD: Volcano Iterator + Heap Churn<br/>(Hàng triệu hàm ảo next(), GC pauses nặng)"]
        DF_Mem["DataFrame: MutableRow + Quasiquotes Codegen<br/>(Tái sử dụng mảng byte in-place, JIT Bytecode)"]
    end
```

---

### 1.1 Trục 1: Biểu diễn Dữ liệu & Tính Minh bạch (Opaque Object vs. Relational Schema & AST)

#### A. Phân tích Bản chất Hệ thống

- **Trong Spark RDD (`RDD[T]`):**
  - Dữ liệu là tập hợp các đối tượng Java/Scala tùy ý nằm rải rác trên bộ nhớ Heap.
  - Khi người dùng viết `rdd.filter(x => x.age > 21)`, đối số truyền vào là một con trỏ hàm ẩn danh (`Function1[T, Boolean]`).
  - Đối với Spark Core, đối tượng `x` và thân hàm kiểm tra hoàn toàn là một **"Hộp đen mờ đục" (Opaque Closure)**. Spark Core không biết `x` gồm những trường nào, trường `age` nằm ở offset nào, và biểu thức `x.age > 21` có ý nghĩa toán học gì.
  - **Hệ quả kiến trúc:** Động cơ không thể can thiệp. Muốn lọc dữ liệu, Spark Core bắt buộc phải nạp toàn bộ khối dữ liệu thô từ đĩa, deserialize toàn bộ các trường thành đối tượng Java hoàn chỉnh trên Heap, rồi mới đẩy vào hàm `Function1` để lấy kết quả `true/false`.
- **Trong Spark SQL DataFrame:**
  - Dữ liệu được định nghĩa bằng một **Lược đồ quan hệ tường minh (Relational Schema)** thông qua `StructType` chứa danh sách các `StructField(name, dataType, nullable)`.
  - Khi người dùng gọi `df.filter(df("age") > 21)` hoặc `df.filter("age > 21")`, hệ thống **hoàn toàn không tạo ra con trỏ hàm ẩn danh**. Thay vào đó, nó tạo ra một **Cây cú pháp trừu tượng (AST)** của các đối tượng biểu thức:
    $$
    \text{GreaterThan}(\text{UnresolvedAttribute}(\text{"age"}), \text{Literal}(21))
    $$
  - Vì toàn bộ cấu trúc dữ liệu và điều kiện lọc được phơi bày minh bạch dưới dạng Cây AST, trình biên dịch Catalyst có thể giải phẫu, tái cấu trúc và tối ưu hóa ở mức độ sâu nhất.

#### B. Tọa độ Dẫn chứng Học thuật & Mã nguồn

- **Bài báo SIGMOD 2015:**
  - *Mục 2.1 (Trang 2, Cột 1):* Nhóm tác giả nhấn mạnh điểm yếu chí mạng của RDD: *"Spark engine lacks structure of the data inside RDDs (which are arbitrary Java/Python objects) and the semantics of user functions (which contain arbitrary code)."*
  - *Mục 3.1 & 3.2 (Trang 3, Cột 2):* Định nghĩa DataFrame là một bảng quan hệ có Schema theo dõi kiểu dữ liệu lồng nhau (*nested data model*).
- **Mã nguồn Apache Spark 1.3.0:**
  - Lớp `DataFrame` chỉ lưu trữ tham chiếu tới `LogicalPlan` và `SQLContext`:[`repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/DataFrame.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/DataFrame.scala#L119-L122>)

    ```scala
    class DataFrame private[sql](
        @transient val sqlContext: SQLContext,
        @DeveloperApi @transient val queryExecution: SQLContext#QueryExecution)
      extends RDDApi[Row] with Serializable
    ```

  - Định nghĩa cây biểu thức `Expression`:
    [`repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/expressions.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/expressions.scala>)

---

### 1.2 Trục 2: Cơ chế Đánh giá & Vòng đời Kế hoạch (Pure Lazy Evaluation vs. Eager Analysis & Lazy Execution)

#### A. Phân tích Bản chất Hệ thống

- **Trong Spark RDD:**
  - Cơ chế đánh giá là **Trì hoãn tuyệt đối (Pure Lazy Evaluation)** từ đầu đến cuối.
  - Khi lập trình viên viết một chuỗi biến đổi dài 20 bước gồm `map`, `filter`, `join`, Spark Core hoàn toàn không làm gì ngoài việc liên kết các con trỏ đối tượng `RDD` lại với nhau thành một đồ thị phụ thuộc (`dependencies`).
  - Nếu lập trình viên gõ sai tên trường trong chuỗi logic hoặc ép kiểu sai, trình biên dịch Scala/Java chỉ kiểm tra kiểu tĩnh của đối tượng `T`. Mọi lỗi logic nghiệp vụ bên trong dữ liệu sẽ âm thầm nằm đó. Phải tới khi gọi một Action (như `.count()` hoặc `.collect()`), tác vụ mới bung ra chạy trên cluster và sập (crash) sau hàng giờ chạy lãng phí.
- **Trong Spark SQL DataFrame:**
  - Vận hành theo mô hình lai cực kỳ tinh vi: **Phân giải ngữ nghĩa tức thì (Eager Analysis) kết hợp Lập kế hoạch & Thực thi trì hoãn (Lazy Planning & Execution)**.
  - Ngay tại thời điểm lập trình viên vừa tạo ra DataFrame (ví dụ: `val df2 = df1.select("non_existent_column")`), constructor của `DataFrame` lập tức **đánh thức pha Phân tích cú pháp (Analysis Phase)** chạy ngay trên Driver:
    1. Tra cứu bảng và cột trong `Catalog`.
    2. Kiểm tra xem cột `"non_existent_column"` có tồn tại trong lược đồ `df1.schema` hay không.
    3. Gán định danh thuộc tính duy nhất (`ExprId`).
    4. Thực hiện ép kiểu tương thích (`Type Coercion`).
  - Nếu có bất kỳ sai lệch nào về tên cột hoặc kiểu dữ liệu, hệ thống ném ngay lập tức ngoại lệ `AnalysisException` ngay tại dòng lệnh vừa gõ (**Fail-fast mechanism**), không cần chờ tới khi Action được gọi!
  - Tuy nhiên, sau khi pha Analysis vượt qua thành công, toàn bộ các pha còn lại (`Optimized Logical Plan`, `SparkPlan`, `ExecutedPlan`) vẫn được giữ ở trạng thái `lazy val` trong đối tượng `QueryExecution`. Chỉ khi người dùng kích hoạt Action, Catalyst mới tối ưu hóa và sinh mã thực thi trên cụm.

#### B. Tọa độ Dẫn chứng Học thuật & Mã nguồn

- **Mã nguồn Apache Spark 1.3.0:**
  - Constructor của `DataFrame` ép phân tích ngữ nghĩa ngay khi khởi tạo:[`repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/DataFrame.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/DataFrame.scala#L130-L139>)

    ```scala
    def this(sqlContext: SQLContext, logicalPlan: LogicalPlan) = {
      this(sqlContext, {
        val qe = sqlContext.executePlan(logicalPlan)
        if (sqlContext.conf.dataFrameEagerAnalysis) {
          qe.assertAnalyzed()  // Ép phân tích ngữ nghĩa ngay lập tức!
        }
        qe
      })
    }
    ```

  - Trong `QueryExecution`, biến `analyzed` bị đánh thức bởi `assertAnalyzed()`, trong khi các biến kế hoạch vật lý và RDD vẫn là `lazy val`:
    [`repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/SQLContext.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/SQLContext.scala#L1068-L1093>)

    ```scala
    protected[sql] class QueryExecution(val logical: LogicalPlan) {
      def assertAnalyzed(): Unit = checkAnalysis(analyzed)

      lazy val analyzed: LogicalPlan = analyzer(logical) // Chạy ngay tại Constructor DF
      lazy val withCachedData: LogicalPlan = {
        assertAnalyzed
        cacheManager.useCachedData(analyzed)
      }
      lazy val optimizedPlan: LogicalPlan = optimizer(withCachedData) // Vẫn ngủ yên (Lazy)
      lazy val sparkPlan: SparkPlan = planner(optimizedPlan).next()  // Vẫn ngủ yên (Lazy)
      lazy val executedPlan: SparkPlan = prepareForExecution(sparkPlan) // Vẫn ngủ yên (Lazy)
      lazy val toRdd: RDD[Row] = executedPlan.execute()              // Chỉ chạy khi Action gọi!
    }
    ```

---

### 1.3 Trục 3: Mô hình Tối ưu hóa & Biến đổi Cây (No Optimizer vs. Catalyst Rule-Based Tree Transformation)

#### A. Phân tích Bản chất Hệ thống

- **Trong Spark RDD:**
  - Động cơ Spark Core là một **"Động cơ thực thi thụ động" (Dumb Execution Engine)**.
  - Nhiệm vụ duy nhất của DAGScheduler trong Spark Core là phân tích đồ thị RDD, tìm các cạnh phụ thuộc rộng (`ShuffleDependency`) để cắt DAG thành các Stage, rồi gửi các `Task` chứa mã byte của closure tới các Worker.
  - Spark Core **hoàn toàn không có năng lực tự thay đổi thứ tự các toán tử**. Nếu người dùng viết:

    ```scala
    rddA.join(rddB).filter(record => record._2._1.age > 30)
    ```

    Spark Core sẽ ngoan ngoãn thực hiện phép Shuffle Join tốn kém toàn bộ hai tập dữ liệu khổng lồ qua mạng, rồi sau đó mới lọc bỏ bản ghi! Trách nhiệm tối ưu hóa bị đẩy hoàn toàn về phía lập trình viên (phải tự nhớ viết `filter` trước `join`).
- **Trong Spark SQL DataFrame:**
  - Được trang bị **Catalyst Query Compiler** — một khung làm việc tối ưu hóa đại số quan hệ Turing-hoàn chỉnh viết bằng Scala.
  - **Mô hình biến đổi cây bất biến (`TreeNode`):** Kế hoạch tính toán là một cấu trúc cây gồm các nút bất biến. Mọi biến đổi được thực hiện thông qua hàm bậc cao `transform` kết hợp cơ chế So khớp mẫu (*Pattern Matching*) của Scala.
  - **Hội tụ điểm dừng (Fixed-Point Convergence):** Các luật tối ưu hóa được gom thành các `Batch`. Mỗi Batch được `RuleExecutor` áp dụng lặp đi lặp lại trên cây:
    $$
    \text{Plan}_0 \xrightarrow{\text{Rules}} \text{Plan}_1 \xrightarrow{\text{Rules}} \dots \xrightarrow{\text{Rules}} \text{Plan}_k \quad (\text{với } \text{Plan}_k \equiv \text{Plan}_{k-1})
    $$

    Quá trình dừng lại khi cây đạt điểm bất động (`curPlan.fastEquals(lastPlan)`) hoặc chạm ngưỡng lặp tối đa (thường là 100 lần).
  - **Các luật tối ưu hóa logic kinh điển (RBO):**
    - **Predicate Pushdown (`PushPredicateThroughJoin`, `PushPredicateThroughProject`):** Tự động đẩy các điều kiện lọc qua phép Join và Project xuống sâu nhất có thể, lọc sạch dữ liệu trước khi Shuffle.
    - **Column Pruning (`ColumnPruning`):** Cắt tỉa triệt để các thuộc tính không được sử dụng ở tầng trên, chỉ giữ lại các cột cần thiết.
    - **Constant Folding & Boolean Simplification:** Tính toán trước các biểu thức hằng số tại compile time (ví dụ: `1 + 1` thành `2`, `x AND true` thành `x`).
  - **Lập kế hoạch vật lý & Mô hình chi phí sơ khởi (Cost-Based Strategy):**
    - Catalyst tự động đánh giá dung lượng các bảng tham gia phép nối. Nếu một bảng có kích thước nhỏ hơn ngưỡng cấu hình `spark.sql.autoBroadcastJoinThreshold` (mặc định 10MB), Catalyst tự động chọn thuật toán **Broadcast Hash Join** (`BroadcastHashJoinExec`) thay vì **Shuffled Hash Join**.
    - Biến đổi độ phức tạp từ Shuffle phân tán đắt đỏ $\mathcal{O}(|R| \log |R| + |S| \log |S| + \text{Network Shuffle})$ thành quét cục bộ song song $\mathcal{O}(|R| + |S|)$ với chi phí mạng bằng 0.

#### B. Tọa độ Dẫn chứng Học thuật & Mã nguồn

- **Bài báo SIGMOD 2015:**
  - *Mục 4.1 & 4.2 (Trang 5-6):* Trình bày cấu trúc Trees và Rules với cơ chế Fixed-Point convergence.
  - *Mục 4.3.2 (Trang 6-7):* Danh mục các luật Logical Optimization (Pushdown, Pruning).
  - *Mục 4.3.3 (Trang 7):* Physical Planning và mô hình Broadcast Join selection.
- **Mã nguồn Apache Spark 1.3.0:**
  - Cơ chế duyệt cây và biến đổi hàm:[`repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/trees/TreeNode.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/trees/TreeNode.scala#L176-L185>)
  - Vòng lặp hội tụ điểm dừng `RuleExecutor`:[`repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/rules/RuleExecutor.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/rules/RuleExecutor.scala#L48-L85>)

    ```scala
    while (continue) {
      curPlan = batch.rules.foldLeft(curPlan) {
        case (plan, rule) => rule(plan)
      }
      iteration += 1
      if (iteration > batch.strategy.maxIterations) continue = false
      if (curPlan.fastEquals(lastPlan)) continue = false // Đạt điểm bất động Fixed-Point!
    }
    ```

  - Định nghĩa các Batch quy tắc trong `DefaultOptimizer`:[`repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala#L33-L57>)
  - Luật đẩy bộ lọc xuyên qua phép Join `PushPredicateThroughJoin`:
    [`repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala#L518-L533>)

    ```scala
    case f @ Filter(filterCondition, Join(left, right, joinType, joinCondition)) =>
      val (leftFilterConditions, rightFilterConditions, commonFilterCondition) =
        split(splitConjunctivePredicates(filterCondition), left, right)
      // Tách và đẩy điều kiện lọc xuống nhánh con tương ứng trước khi Join!
      val newLeft = leftFilterConditions.reduceLeftOption(And).map(Filter(_, left)).getOrElse(left)
      val newRight = rightFilterConditions.reduceLeftOption(And).map(Filter(_, right)).getOrElse(right)
      Join(newLeft, newRight, Inner, newJoinCond)
    ```

---

### 1.4 Trục 4: Mô hình Bộ nhớ & Quản lý Đối tượng JVM (Heap Churn vs. Reusable Row & Codegen)

#### A. Phân tích Bản chất Hệ thống

- **Trong Spark RDD:**
  - Vận hành theo mô hình kéo truyền thống (**Volcano Iterator Model**).
  - Mỗi bản ghi dữ liệu di chuyển qua các toán tử là một **Java Object độc lập cấp phát trên Heap** (ví dụ: `scala.Tuple2`, `java.lang.String`).
  - Trong một vòng lặp xử lý 100 triệu dòng, nếu qua 3 toán tử `map`, hệ thống sẽ cấp phát hàng trăm triệu đối tượng tạm thời ngắn hạn. Điều này tạo ra áp lực rác kinh hoàng (**Garbage Collection Churn**), khiến JVM liên tục kích hoạt các đợt dừng toàn bộ ứng dụng (*Stop-the-world GC Pauses*) để dọn dẹp bộ nhớ, làm suy giảm nghiêm trọng thông lượng CPU.
- **Trong Spark SQL DataFrame:**
  - **Kỹ thuật Tái sử dụng Đối tượng Hàng (Reusable MutableRow):**
    - Thay vì cấp phát một đối tượng `Row` mới cho mỗi bản ghi, các toán tử vật lý của Spark SQL (như `Project`, `Filter`) **chỉ cấp phát duy nhất MỘT đối tượng `GenericMutableRow` cho toàn bộ một Phân vùng dữ liệu (Partition)**!
    - Khi con trỏ duyệt qua luồng dữ liệu, phương thức chiếu `apply(input: Row)` chỉ đơn giản là tính toán giá trị và **ghi đè trực tiếp (in-place mutation)** vào mảng nội tại của đối tượng `mutableRow` có sẵn.
    - Chi phí cấp phát đối tượng trên Heap giảm từ $\mathcal{O}(N)$ xuống còn $\mathcal{O}(1)$ trên mỗi partition!
  - **Kỹ thuật Sinh mã thực thi máy ảo tại Runtime (Scala Quasiquotes Codegen):**
    - Trên các hệ thống tính toán trong bộ nhớ RAM, CPU trở thành điểm nghẽn cổ chai chính. Mô hình thông dịch biểu thức truyền thống đòi hỏi duyệt cây `eval(row)`, phát sinh hàng tỷ lời gọi hàm ảo (`virtual function call`), làm tràn bộ nhớ đệm CPU Instruction Cache và gây lỗi dự đoán rẽ nhánh (*Branch Misprediction*).
    - Catalyst sử dụng tính năng **Scala Quasiquotes** (`q"""..."""`) để ghép các cây biểu thức thành mã nguồn Scala/Java nguyên khối tại runtime (`GenerateProjection`, `GeneratePredicate`), sau đó dùng Scala Toolbox biên dịch thẳng thành **JVM Bytecode**.
    - Dữ liệu nguyên thủy (`int`, `long`, `double`) được tính toán trực tiếp trên các thanh ghi CPU (Registers) mà không bị bọc hộp (*unboxed*), đạt tốc độ thực thi tương đương mã C/C++ viết tay.

#### B. Tọa độ Dẫn chứng Học thuật & Mã nguồn

- **Bài báo SIGMOD 2015:**
  - *Mục 4.3.4 (Trang 7-8):* Trình bày cơ chế sinh mã bytecode bằng Quasiquotes để vượt qua điểm nghẽn CPU và chi phí hàm ảo.
- **Mã nguồn Apache Spark 1.3.0:**
  - Toán tử vật lý `Project` chỉ khởi tạo 1 `resuableProjection` duy nhất cho toàn bộ partition:[`repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/execution/basicOperators.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/execution/basicOperators.scala#L40-L43>)

    ```scala
    override def execute() = child.execute().mapPartitions { iter =>
      val resuableProjection = buildProjection() // CHỈ KHỞI TẠO 1 LẦN DUY NHẤT TRÊN PARTITION!
      iter.map(resuableProjection)
    }
    ```

  - Lớp `InterpretedMutableProjection` ghi đè trực tiếp lên cùng một đối tượng `mutableRow`:[`repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Projection.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/Projection.scala#L56-L73>)

    ```scala
    case class InterpretedMutableProjection(expressions: Seq[Expression]) extends MutableProjection {
      private[this] var mutableRow: MutableRow = new GenericMutableRow(exprArray.size)
      override def apply(input: Row): Row = {
        var i = 0
        while (i < exprArray.length) {
          mutableRow(i) = exprArray(i).eval(input) // Ghi đè in-place, không cấp phát mới!
          i += 1
        }
        mutableRow
      }
    }
    ```

  - Hạ tầng sinh mã Quasiquotes:
    [`repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/GenerateProjection.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/GenerateProjection.scala#L29-L60>)

---

### 1.5 Bảng Đối Chiếu Ma Trận Toàn Diện: RDD vs. DataFrame Dưới Góc Nhìn Spark Engine

| Tiêu chí Kiến trúc | Spark RDD (Spark Core) | Spark SQL DataFrame (Catalyst Engine) | Tác động Hiệu năng / Hệ quả Hệ thống |
| :--------------------------------- | :---------------------------------------------------- | :------------------------------------------------------------- | :-------------------------------------------------------------------------------------------------------- |
| **Bản chất trừu tượng** | Tập hợp đối tượng JVM `RDD[T]`. | Cây kế hoạch logic `LogicalPlan AST`. | RDD biểu diễn dữ liệu cụ thể; DataFrame biểu diễn ý định tính toán dạng khai báo. |
| **Cấu trúc dữ liệu** | Hộp đen mờ đục (`Opaque object`). | Lược đồ quan hệ minh bạch (`StructType`, `Row`). | Catalyst có thể bóc tách từng cột để tối ưu hóa, RDD không thể. |
| **Ngữ nghĩa toán tử** | Hàm đóng kín ẩn danh (`Function1[T, R]`). | Cây biểu thức đại số (`Expression AST`). | Cho phép rewrite, rút gọn hằng số, đẩy điều kiện lọc xuống sâu. |
| **Cơ chế đánh giá** | Trì hoãn tuyệt đối (**Pure Lazy**). | Lai: **Eager Analysis** + **Lazy Execution**. | Bắt lỗi sai schema ngay tại Driver (Fail-fast); tối ưu hóa trước khi chạy. |
| **Năng lực tối ưu hóa** | Không có (Dumb DAGScheduler). | Tối ưu hóa tự động toàn diện qua Catalyst RBO/CBO. | Tự động chọn Broadcast Join, đẩy bộ lọc, cắt tỉa cột mà người dùng không cần can thiệp. |
| **Cấp phát bộ nhớ** | Tạo đối tượng mới trên Heap cho mỗi record. | Tái sử dụng in-place 1 đối tượng `GenericMutableRow`. | Giảm thiểu GC Pause từ hàng chục giây xuống gần bằng 0. |
| **Mô hình thực thi CPU** | Volcano Iterator gọi hàm ảo `eval()`/`next()`. | Quasiquotes sinh Java Bytecode tại Runtime. | Dữ liệu tính trực tiếp trên thanh ghi CPU, triệt tiêu chi phí hàm ảo. |
| **Tốc độ trên Python** | Rất chậm (Serialize IPC sang tiến trình Python). | Ngang ngửa Scala (Dữ liệu nằm trọn trong JVM). | PySpark DataFrame nhanh hơn PySpark RDD gấp **$10\times$** (SIGMOD '15 Sec 6.2). |

---

## PHẦN 2: GIẢI PHÃU CÂU HỎI 2 — VAY MƯỢN Ý TƯỞNG CỦA TITIAN CHO DATAFRAME: KHẢ THI HAY KHÔNG VÀ NÚT THẮT CỐT TỬ Ở ĐÂU?

### 2.1 Bản chất Kiến trúc Phả hệ Dữ liệu của Titian (VLDB 2016)

Hệ thống **Titian** (VLDB 2016) giải quyết bài toán truy vết nguồn gốc dữ liệu cấp dòng (*fine-grained tuple-level provenance*) trên quy mô phân tán lớn với chi phí cực thấp (**Overhead < 30%**). Kiến trúc của Titian được xây dựng dựa trên 3 trụ cột kỹ thuật:

```mermaid
sequenceDiagram
    autonumber
    participant H as TapHadoopLRDD (Đầu Stage)
    participant M as Narrow Transforms (map / filter)
    participant TC as TaskContextImpl (currentInputId)
    participant T as TapPreShuffleLRDD (Cuối Stage)
    participant B as LongIntByteBuffer (Lineage Buffer)

    H->>TC: Đọc dòng k -> Gán currentInputId = PackIntIntoLong(splitId, k)
    H->>M: Đẩy dữ liệu qua chuỗi Iterator
    Note over M: Dữ liệu biến đổi in-thread trong cùng 1 Task
    M->>T: Dòng kết quả cuối Stage tới toán tử Tap
    T->>TC: Lấy currentInputId hiện tại của luồng
    T->>B: Ghi nhị phân: (newRecordId -> currentInputId)
    T-->>B: Lưu phả hệ riêng biệt, dữ liệu đi tiếp sang Shuffle
```

1. **Tách biệt Dòng Dữ liệu và Dòng Phả hệ (Decoupled Data & Lineage Flow):** Không đính kèm nhãn phụ vào từng bản ghi dữ liệu (như giải pháp RAMP làm phình record 200%), dữ liệu gốc vẫn chạy tự do, còn phả hệ được ghi ngầm ra bộ đệm nhị phân riêng.
2. **Kỹ thuật Bắt mẫu tại Ranh giới Stage (Stage Boundary Taps):** Không ghi nhận phả hệ giữa các toán tử hẹp (`map`, `filter`). Chỉ chèn Tap ở đầu Stage (`TapHadoopLRDD`, `TapPostShuffleLRDD`) và cuối Stage (`TapPreShuffleLRDD`). Trong nội bộ Stage, Titian lợi dụng tính chất thực thi đơn luồng của Task để dùng một biến tạm `TaskContextImpl.currentInputId` liên kết dòng đầu vào với các dòng đầu ra trung gian.
3. **Mã hóa Định danh Không Xung đột Phân tán (`PackIntIntoLong`):** Ghép Partition ID (16 bit) và Local Record ID (32 bit) thành số nguyên 64-bit `Long`. Kỹ thuật này biến truy vấn phả hệ ngược (*Backward Tracing*) thành phép **Local Join trên từng phân vùng mà không cần thực hiện Shuffle qua mạng**!

- **Tọa độ Mã nguồn Titian:**
  - Lớp `TapLRDD` và cơ chế ghi bộ đệm phả hệ:[`repos/titian-spark-provenance/src/main/scala/org/apache/spark/lineage/rdd/TapLRDD.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/titian-spark-provenance/src/main/scala/org/apache/spark/lineage/rdd/TapLRDD.scala#L67-L79>)
  - Phương thức `tap`:
    [`repos/titian-spark-provenance/src/main/scala/org/apache/spark/lineage/rdd/TapLRDD.scala`](<file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/titian-spark-provenance/src/main/scala/org/apache/spark/lineage/rdd/TapLRDD.scala#L112-L120>)

    ```scala
    def tap(record: T) = {
      val id = newRecordId()
      buffer.put(PackIntIntoLong(splitId, id), tContext.currentInputId)
      if (isLast) (record, PackIntIntoLong(splitId, id)).asInstanceOf[T] else record
    }
    ```

---

### 2.2 Năm Nút Thắt Cốt Tử Khi Mang Titian Sang Thế Giới DataFrame

Nếu cố tình mang nguyên bản cơ chế bọc proxy RDD của Titian áp dụng cho DataFrame, hệ thống sẽ **sụp đổ hoàn toàn** do vấp phải 5 nút thắt kiến trúc nền tảng sau:

```
┌────────────────────────────────────────────────────────────────────────────────────────┐
│               5 NÚT THẮT CỐT TỬ KHI MANG TITIAN SANG SPARK SQL DATAFRAME               │
└──────────────────────────────────────────┬─────────────────────────────────────────────┘
                                           │
  ┌───────────────────┬────────────────────┼────────────────────┬────────────────────┐
  ▼                   ▼                    ▼                    ▼                    ▼
【 Nút thắt 1 】     【 Nút thắt 2 】      【 Nút thắt 3 】     【 Nút thắt 4 】     【 Nút thắt 5 】
Catalyst Rewriting   Reusable Row          Runtime Codegen      Filter Pushdown      Đại số Quan hệ
& Xóa nhòa ranh      In-place Mutation     Bypass Iterator      & Lệch pha chỉ số    Phức tạp (Outer Join,
giới toán tử.        (Heap Churn Dilemma). (Mất điểm can thiệp).dòng nguồn gốc.       Aggregation N-N).
```

---

#### Nút thắt 1: Catalyst Rule Rewriting & Xóa nhòa Ranh giới Toán tử (Boundary Dissolution)

- **Cơ chế ở RDD:** Chuỗi RDD do lập trình viên viết có ranh giới phân tách tường minh giữa các đối tượng: `HadoopRDD -> FilteredRDD -> MappedRDD -> ShuffledRDD`. Titian chỉ cần chen đối tượng proxy `TapLRDD` vào giữa hai mắt xích RDD bất kỳ để nghe lén dòng dữ liệu.
- **Nghịch lý ở DataFrame:** Người dùng không viết RDD, người dùng viết biểu thức DSL. Kế hoạch này đi qua Catalyst và bị biến đổi toàn diện:
  - Các toán tử bị gộp lại (*Operator Fusion*), đảo ngược vị trí (*Rule Rewriting*), hoặc bị xóa sổ hoàn toàn (*Dead Code Elimination*, *Filter Subsumption*).
  - Ví dụ: `df.filter(c1).select(...).filter(c2)` sẽ bị Catalyst gom thành một toán tử `Project(Filter(c1 AND c2))`.
  - **Hậu quả:**
    - Nếu chèn Tap ở tầng RDD sau khi Catalyst đã biên dịch: Ranh giới toán tử logic ban đầu đã biến mất. Người dùng muốn biết *"Dòng kết quả này sinh ra từ bước `filter` hay bước `select` nào trong DataFrame?"* thì hệ thống hoàn toàn bất lực vì kế hoạch RDD thực thi không còn phản ánh cấu trúc code ban đầu!
    - Nếu chèn Tap ở tầng Logical Plan trước khi Catalyst tối ưu: Các quy tắc RBO chuẩn của Catalyst (`PushPredicateThroughJoin`, `ColumnPruning`) không nhận diện được nút Tap lạ lẫm này, dẫn đến việc bộ tối ưu bị vô hiệu hóa hoặc sinh ra kế hoạch sai lệch ngữ nghĩa.

---

#### Nút thắt 2: Xung đột Vòng đời Bộ nhớ — Reusable Row vs. Lineage Capture (The Heap Churn Dilemma)

- **Cơ chế ở RDD:** Mỗi bản ghi là một Java Object độc lập trên Heap. Khi `TapLRDD` tiếp nhận `record: T`, nó có thể giữ con trỏ tham chiếu hoặc bọc thành `Tuple2(record, lineageId)` mà không sợ đối tượng bị thay đổi trạng thái ngầm.
- **Nghịch lý ở DataFrame:** Như đã phân tích tại Mục 1.4, Spark SQL triệt tiêu GC Pauses bằng cách **tái sử dụng duy nhất một đối tượng `GenericMutableRow` trên mỗi partition**:

  ```scala
  // basicOperators.scala dòng 40-43
  val resuableProjection = buildProjection()
  iter.map(resuableProjection) // Ghi đè in-place giá trị các cột cho từng dòng!
  ```

- **Hậu quả:**
  - Nếu Tap Operator muốn lưu trữ lại một phần dữ liệu dòng (để phục vụ truy vấn provenance sau này), nó **tuyệt đối không thể giữ tham chiếu tới đối tượng `Row`**! Bởi vì ngay ở bước lặp `iter.next()` kế tiếp, toàn bộ mảng dữ liệu bên trong `Row` đó sẽ bị ghi đè bởi dòng tiếp theo!
  - Để lưu được dòng, Tap Operator **bắt buộc phải gọi `Row.copy()`** (sao chép toàn bộ mảng thuộc tính ra một vùng nhớ Heap mới).
  - Việc gọi `Row.copy()` trên hàng trăm triệu dòng dữ liệu sẽ **đập tan hoàn toàn lợi thế hiệu năng zero-allocation của Spark SQL**, biến hệ thống trở lại cơn ác mộng tràn bộ nhớ và GC pauses kéo dài mà chính Spark SQL sinh ra để xóa bỏ!

---

#### Nút thắt 3: Sinh mã máy Quasiquotes vô hiệu hóa cơ chế can thiệp Iterator (Invalidation of Iterator Interception)

- **Cơ chế ở RDD:** Dữ liệu di chuyển tuần tự qua các hàm ảo của mô hình Volcano Iterator: `child.iterator().map(record => tap(record))`. Titian dựa 100% vào việc chèn hàm `tap` vào chuỗi hàm ảo này.
- **Nghịch lý ở DataFrame:** Catalyst kích hoạt hạ tầng sinh mã runtime (**Quasiquotes Runtime Codegen** trong Spark 1.3 và tiến hóa lên **Whole-Stage Codegen** trong các bản Spark kế tiếp):
  - Toàn bộ chuỗi tính toán `Scan -> Filter -> Project` được biên dịch thành một khối mã bytecode Java duy nhất.
  - Vòng lặp `while` chạy trực tiếp trên các biến nguyên thủy cấp thấp. **Ranh giới `Iterator.next()` giữa các toán tử bị triệt tiêu hoàn toàn**!
- **Hậu quả:** Không còn các lời gọi hàm ảo `iter.map()` để Titian chen chân vào gán biến luồng `TaskContextImpl.currentInputId`. Bất kỳ nỗ lực can thiệp nào từ bên ngoài đều thất bại trừ khi can thiệp trực tiếp vào bộ sinh mã Bytecode của Catalyst.

---

#### Nút thắt 4: Đẩy bộ lọc và Cắt tỉa cột làm mất ánh xạ 1-1 giữa Dòng vật lý và Bản ghi logic (Storage Index Decoupling)

- **Cơ chế ở RDD:** Khi người dùng đọc tệp qua `sc.textFile()`, bản ghi thứ 0 đọc vào chính xác là dòng thứ 0 của tệp trên HDFS. Bộ đếm tự tăng `newRecordId()` của Titian (`nextRecord += 1`) bảo toàn hoàn hảo quan hệ ánh xạ 1-1 với thứ tự vật lý của tập dữ liệu nguồn.
- **Nghịch lý ở DataFrame:** Spark SQL cung cấp cơ chế **Data Source API** với giao diện `PrunedFilteredScan` (Section 4.4.1, Page 8):
  - Catalyst đẩy thẳng các biểu thức lọc xuống tận định dạng lưu trữ cột (Parquet / ORC) hoặc kho dữ liệu ngoài (MySQL qua JDBC).
  - Storage Engine sử dụng thống kê Min/Max và Dictionary Filter để **bỏ qua hàng loạt khối dữ liệu (Row Groups)** ngay từ tầng đĩa cứng. Hàng triệu dòng không thỏa mãn điều kiện lọc bị loại bỏ trước khi dữ liệu được nạp vào RAM của Spark Worker!
- **Hậu quả:**
  - Bản ghi vật lý đầu tiên mà Spark Engine đọc được trong RAM có thể thực chất là bản ghi thứ 500.000 trong tệp Parquet gốc!
  - Bộ đếm tự tăng ngây thơ `nextRecord += 1` của Titian sẽ đánh số bản ghi này là `ID = 0`, làm **lệch pha hoàn toàn** so với tọa độ bản ghi thực tế tại nguồn dữ liệu. Không thể thực hiện truy vết ngược (*Backward Lineage*) về đúng bản ghi nguồn ban đầu!

---

#### Nút thắt 5: Quan hệ N-N phức tạp và Thuộc tính Ảo của Đại số Quan hệ (Relational Complexity)

- **Cơ chế ở RDD:** Titian chỉ thiết kế cho các phép toán Map-Reduce cơ bản trên cặp khóa-giá trị (`map`, `flatMap`, `reduceByKey`, `join` trên `PairRDD`). Phả hệ dừng lại ở mức liên kết khóa (Key-level lineage) hoặc dòng 1-1, 1-N thô.
- **Nghịch lý ở DataFrame:** Đại số quan hệ phong phú và phức tạp hơn rất nhiều:
  - **Outer Joins (Left / Right / Full Outer Join):** Sinh ra các dòng kết quả chứa giá trị `NULL` cho các cột của bảng không khớp. Các giá trị `NULL` này là **thuộc tính ảo** được sinh ra bởi logic toán tử, không bắt nguồn từ bất kỳ bản ghi vật lý nào của bảng đối ứng! Cơ chế ánh xạ ID nhị phân thô của Titian không thể biểu diễn được nguồn gốc của thuộc tính ảo này.
  - **Phép Gom nhóm Tổng hợp (`Aggregation` - SUM, AVG, COUNT):** Một dòng kết quả ở đầu ra phụ thuộc vào tập hợp hàng ngàn dòng đầu vào. Người dùng truy vấn phả hệ trên SQL đòi hỏi câu trả lời mang tính giải thích điều kiện (*Why-Provenance*: Tại sao dòng này xuất hiện? *How-Provenance*: Dòng này được tính bằng công thức nào?). Cơ chế gán nhãn đơn giản của Titian hoàn toàn bất lực trước ngữ nghĩa tập hợp quan hệ.

---

### 2.3 Lời Giải Kiến Trúc: Di Chuyển Từ "RDD Proxy" Sang "Catalyst-Aware Lineage"

Dù không thể bê nguyên xi mã nguồn của Titian, chúng ta **hoàn toàn có thể kế thừa 3 triết lý học thuật nền tảng của Titian** nếu chúng ta nâng cấp tầng can thiệp từ RDD lên thẳng **Cây cú pháp trừu tượng của Catalyst**:

```
           ┌─────────────────────────────────────────────────────────────┐
           │     CHUYỂN DỊCH TẦNG KIẾN TRÚC PHẢ HỆ DỮ LIỆU TRÊN SPARK    │
           └──────────────────────────────┬──────────────────────────────┘
                                          │
            ┌─────────────────────────────┴─────────────────────────────┐
            ▼                                                           ▼
  【 MÔ HÌNH TITIAN (VLDB 2016) 】                             【 MÔ HÌNH CATALYST-AWARE LINEAGE 】
• Tầng can thiệp: Nhân Spark Core (RDD).                    • Tầng can thiệp: Bộ tối ưu Catalyst (SparkPlan).
• Cơ chế: Bọc proxy `TapLRDD` trên Iterator.                • Cơ chế: Nút vật lý `TapExec` trên Cây AST.
• Điểm chèn: Thủ công tại ranh giới Stage.                 • Điểm chèn: Catalyst Rule tự động sau pha RBO.
• Bộ nhớ: Phụ thuộc JVM Heap.                              • Bộ nhớ: Khớp với Reusable `MutableRow`.
• Codegen: Bị vô hiệu hóa bởi WSCG.                        • Codegen: Tích hợp trực tiếp mã ghi log vào Codegen.
• Độ tương thích: TUYỆT CHỦNG TRÊN SPARK HIỆN ĐẠI.          • Độ tương thích: TƯƠNG THÍCH HOÀN HẢO VỚI SPARK SQL.
```

#### Bản Thiết Kế Thi Công (Engineering Blueprint) Cho Catalyst-Aware Lineage

```mermaid
flowchart TD
    subgraph LogicalOptimization["1. Tối Ưu Hóa Kế Hoạch Logic (Catalyst RBO)"]
        LP["Logical Plan"] --> Rules["DefaultOptimizer<br/>(Pushdown, Pruning, ConstantFolding)"]
        Rules --> OLP["Optimized Logical Plan"]
    end

    subgraph PhysicalPlanning["2. Lập Kế Hoạch Vật Lý & Chèn Phả Hệ"]
        OLP --> Strategies["SparkStrategies (Planning)"]
        Strategies --> RawPP["Physical Plan (SparkPlan)"]
        RawPP --> LineageRule["Custom Rule: InsertLineageTaps<br/>(Chèn TapExec tại Shuffle Exchange)"]
        LineageRule --> InstrumentedPP["Instrumented Physical Plan"]
    end

    subgraph ExecutionCodegen["3. Thực Thi Phân Tán & Sinh Mã"]
        InstrumentedPP --> Codegen["Codegen / Quasiquotes Integration"]
        Codegen --> Exec["Executed RDD[InternalRow]"]
        Exec --> LineageBuf["LongIntByteBuffer<br/>(PackIntIntoLong: Partition + Offset)"]
    end
```

1. **Định nghĩa Toán tử Tap cấp Vật lý (`TapExec`):**
   - Xây dựng một lớp `case class TapExec(child: SparkPlan) extends SparkPlan`.
   - `TapExec` đóng vai trò là một nút vật lý hợp lệ trong cây thực thi của Spark SQL. Phương thức `output` kế thừa nguyên vẹn từ `child.output`, bảo toàn 100% schema quan hệ mà không làm biến dạng dữ liệu.
2. **Quy tắc Chèn Tự động trong Catalyst (`InsertLineageTaps Rule`):**
   - Thay vì bắt lập trình viên phải gọi hàm bọc RDD thủ công, chúng ta hiện thực một luật tối ưu:

     ```scala
     case class InsertLineageTaps(sqlContext: SQLContext) extends Rule[SparkPlan]
     ```

   - Luật này được đưa vào pha `prepareForExecution` (ngay trước khi gọi `executedPlan.execute()`).
   - **Lợi ích cốt tử:** Tại thời điểm này, toàn bộ các luật RBO (Pushdown, Pruning, Folding) đã hoàn tất và cây đã đạt điểm bất động (`FixedPoint`). Việc chèn `TapExec` tại các vị trí ranh giới trao đổi dữ liệu phân tán (`ExchangeExec` / `ShuffleExchange`) diễn ra tự động, an toàn tuyệt đối và không làm cản trở bất kỳ tối ưu hóa quan hệ nào!
3. **Kế thừa Kỹ thuật Đóng gói Định danh Nhị phân (`PackIntIntoLong`):**
   - Vẫn duy trì cơ chế nén tuyệt vời của Titian: Ghép `partitionId` (16 bit) và `recordOffset` (32 bit) vào số nguyên 64-bit `Long`.
   - Lưu trữ phả hệ vào các bộ đệm nhị phân phân vùng cục bộ (`LongIntByteBuffer`), đảm bảo truy vấn phả hệ ngược vẫn đạt tốc độ cực cao thông qua Local Join mà không cần Shuffle.
4. **Tích hợp Tầng Sinh Mã (Codegen-Aware Capture):**
   - Trong phương thức sinh mã bytecode (`doCodeGen`), `TapExec` chèn trực tiếp các lệnh bytecode ghi ID vào bộ đệm `buffer.put(outputId, inputId)`.
   - Việc ghi phả hệ diễn ra song song ngay trong vòng lặp nhị phân của CPU, hoàn toàn không cần gọi `Row.copy()` và không phát sinh bất kỳ đối tượng trung gian nào trên JVM Heap!
5. **Đồng bộ Định danh với Tầng Lưu trữ Ngoài (Storage-Aware Row Indexing):**
   - Đối với các nguồn dữ liệu có cơ chế lọc đẩy xuống đĩa (`PrunedFilteredScan`), hệ thống yêu cầu Storage Engine trả về kèm một cột siêu dữ liệu ẩn: `RowIndex` hoặc `RecordNumber` thực tế trong file gốc.
   - Định danh phả hệ sẽ sử dụng trực tiếp `RowIndex` này thay vì bộ đếm tự tăng ngây thơ `nextRecord += 1`, hàn gắn trọn vẹn sự đứt gãy giữa chỉ số vật lý và bản ghi logic.

---

## PHẦN 3: ĐỐI CHIẾU THỰC NGHIỆM VÀ ĐÁNH GIÁ ĐỘC LẬP

### 3.1 Dữ liệu Đo đạc Thực nghiệm Từ Bài báo SIGMOD 2015

Bài báo SIGMOD 2015 công bố kết quả đo đạc trên tập truy vấn chuẩn **Big Data Benchmark** (do UC Berkeley xây dựng, chạy trên cụm Amazon EC2 gồm các node `m2.4xlarge`):

```
Thời gian thực thi truy vấn (Đơn vị: Giây - Càng thấp càng tốt)
┌───────────────────────────┬──────────────┬──────────────┬────────────────┐
│ Loại truy vấn             │ Shark        │ Impala       │ Spark SQL      │
├───────────────────────────┼──────────────┼──────────────┼────────────────┤
│ Query 1a: Scan & Filter   │ 1.8 s        │ 1.6 s        │ 1.5 s          │
│ Query 2a: Aggregation     │ 4.5 s        │ 2.1 s        │ 2.3 s          │
│ Query 3a: Join            │ 28.0 s       │ 18.0 s       │ 16.5 s         │
│ Query 4: External UDF/ML  │ 110.0 s      │ Không hỗ trợ │ 22.0 s         │
└───────────────────────────┴──────────────┴──────────────┴────────────────┘
```

#### Phân tích Chênh lệch Hiệu năng

1. **So với Shark:** Spark SQL vượt trội hơn Shark từ **$2\times$ đến $5\times$**. Nguyên nhân: Shark phụ thuộc vào Hive SerDe cồng kềnh tạo ra quá nhiều đối tượng JVM trung gian, và trình tối ưu của Hive thiếu các luật Constant Folding và Quasiquotes Codegen mạnh mẽ như Catalyst.
2. **So với PySpark RDD Nguyên bản (Native PySpark):**
   - Trong các truy vấn tổng hợp và lọc, DataFrame chạy nhanh hơn PySpark RDD lên tới **$10\times$** (Section 6.2, Figure 6).
   - **Bản chất kỹ thuật:** Trong PySpark RDD, mọi dòng dữ liệu phải được serialize qua Unix Socket sang tiến trình con Python runtime để chạy lambda function. Trong PySpark DataFrame, Python chỉ đóng vai trò gửi Cây cú pháp logic AST cho Driver; toàn bộ dữ liệu nhị phân nằm trọn trong JVM và được tính toán bằng mã máy bytecode đã tối ưu hóa.

---

### 3.2 Phản Biện Học Thuật & Giả Định Ngầm Định (Critical Academic Review)

Áp dụng nguyên tắc phản biện khoa học chuẩn mực, chúng ta bóc tách các **Giả định ngầm định (Unstated Assumptions)** mà các tác giả bài báo không trình bày chi tiết:

#### 1. Đối với Bài báo Spark SQL (SIGMOD 2015)

- **Giả định ngầm về giới hạn của Scala Quasiquotes:** Nhóm tác giả ca ngợi việc dùng Scala Quasiquotes để sinh mã runtime. Tuy nhiên, trên thực tế sản xuất, Quasiquotes chỉ tối ưu hóa được các biểu thức đơn lẻ (`Expression-level codegen`). Khi câu truy vấn có hàng trăm phép tính phức tạp, Quasiquotes sinh ra các phương thức Java vượt quá giới hạn **64KB Bytecode per Method** của chuẩn JVM Specification, khiến trình biên dịch JIT từ chối tối ưu hóa (*JIT bailing out*). Đây chính là nguyên nhân ngầm buộc Databricks sau này phải đập bỏ một phần Quasiquotes để phát triển *Project Tungsten* và *Whole-Stage Codegen*.
- **Giả định về dung lượng bộ nhớ Driver trong Eager Analysis:** Việc ép phân tích ngữ nghĩa ngay lập tức (`qe.assertAnalyzed()`) giả định rằng Driver luôn có kết nối mạng thông suốt và độ trễ thấp tới Hive Metastore / Catalog. Trong các hệ thống lớn với hàng chục ngàn phân vùng, việc tải metadata tại Driver trong pha Analysis có thể gây nghẽn cổ chai Driver OOM (Out-of-Memory).

#### 2. Đối với Bài báo Titian (VLDB 2016)

- **Giả định ngầm về sự tồn tại vĩnh cửu của mô hình Volcano Iterator:** Toàn bộ công trình Titian đặt cược vào việc Spark sẽ luôn vận hành theo mô hình kéo hàm ảo trên JVM Heap (`RDD.iterator()`). Khi cộng đồng chuyển hướng sang xử lý dữ liệu dạng cột trên bộ nhớ ngoài Heap (*Off-Heap Binary UnsafeRow*) và dung hợp toán tử (*Operator Fusion*), toàn bộ phần lõi thi công của Titian bị cô lập và không thể tích hợp được vào các phiên bản Spark SQL hiện đại nếu không được tái thiết kế ở tầng Catalyst.

---

## PHẦN 4: KẾT LUẬN & THƯỚC ĐO LÀM CHỦ KIẾN TRÚC

Qua quá trình nghiên cứu sâu sắc bài báo SIGMOD 2015, VLDB 2016 và đối chiếu trực tiếp trên mã nguồn hệ thống `repos/spark-1.3.0/` và `repos/titian-spark-provenance/`, chúng ta có thể đúc kết câu trả lời dứt khoát cho Thầy Đặng:

1. **DataFrame khác RDD thế nào dưới góc nhìn Spark Engine?**Khác biệt cốt tử không nằm ở sự tiện lợi của hàm gọi, mà là sự thay đổi bản chất từ **Mô hình Điện toán Thủ tục Hộp Đen (Black-box Procedural Computing)** sang **Mô hình Trình Biên Dịch Truy Vấn Phân Tán Dạng Khai Báo (Declarative Query Compiler)**. DataFrame sở hữu Schema minh bạch, kích hoạt Eager Analysis để phát hiện lỗi tức thì, tận dụng Catalyst RBO/CBO để tự động tối ưu hóa đại số quan hệ, và sử dụng cơ chế Reusable Row kết hợp Runtime Codegen để đánh bại rào cản GC và hàm ảo JVM.
2. **Có thể vay mượn ý tưởng của Titian cho DataFrame không? Nút thắt nằm ở đâu?**
   **Có thể vay mượn triết lý, nhưng phải thay đổi toàn diện tầng thi công.** Nút thắt cốt tử nằm ở sự xung đột không thể dung hòa giữa mô hình *bọc proxy RDD lỏng lẻo trên Heap* của Titian với *cơ chế xóa nhòa ranh giới toán tử, tái sử dụng bộ nhớ in-place và sinh mã nhị phân* của Catalyst. Để duy trì phả hệ dữ liệu trên DataFrame, con đường duy nhất là **Catalyst-Aware Lineage** — biến hệ thống phả hệ thành một công dân hạng nhất (First-class citizen) được hiểu, tối ưu hóa và sinh mã trực tiếp bởi chính bộ biên dịch Catalyst.

---

## TÀI LIỆU THAM KHẢO HỌC THUẬT (REFERENCES)

1. **Michael Armbrust, Reynold S. Xin, Cheng Lian, Yin Huai, Davies Liu, Joseph K. Bradley, Xiangrui Meng, Tomer Kaftan, Michael J. Franklin, Ali Ghodsi, Matei Zaharia.** *Spark SQL: Relational Data Processing in Spark.* In Proceedings of the 2015 ACM SIGMOD International Conference on Management of Data (SIGMOD '15), Melbourne, VIC, Australia, pages 1383–1394, 2015.
2. **Matteo Interlandi, Kshitij Shah, Sai Deep Tetali, Muhammad Ali Gulzar, Seunghyun Yoo, Miryung Kim, Todd Millstein, Tyson Condie.** *Titian: Data Provenance Support in Large-Scale Distributed Systems.* Proceedings of the VLDB Endowment (PVLDB), 9(3):216–227, 2015 / VLDB 2016, New Delhi, India.
3. **Matei Zaharia, Mosharaf Chowdhury, Tathagata Das, Ankur Dave, Justin Ma, Murphy McCauley, Michael J. Franklin, Scott Shenker, Ion Stoica.** *Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Computing.* In Proceedings of the 9th USENIX Conference on Networked Systems Design and Implementation (NSDI '12), San Jose, CA, 2012.
4. **Reynold S. Xin, Josh Rosen, Matei Zaharia, Michael J. Franklin, Scott Shenker, Ion Stoica.** *Shark: SQL and Rich Analytics at Scale.* In Proceedings of the 2013 ACM SIGMOD International Conference on Management of Data (SIGMOD '13), New York, NY, pages 13–24, 2013.
