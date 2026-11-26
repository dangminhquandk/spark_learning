# BÁO CÁO NGHIÊN CỨU HỆ THỐNG: SPARK SQL & BỘ TỐI ƯU HÓA CATALYST (SIGMOD 2015)

> **Tên bài báo:** *Spark SQL: Relational Data Processing in Spark*  
> **Tác giả:** Michael Armbrust, Reynold S. Xin, Cheng Lian, Yin Huai, Davies Liu, Joseph K. Bradley, Xiangrui Meng, Tomer Kaftan, Michael J. Franklin, Ali Ghodsi, Matei Zaharia  
> **Đơn vị công tác:** Databricks Inc., UC Berkeley AMPLab, MIT CSAIL  
> **Hội nghị xuất bản:** *ACM SIGMOD International Conference on Management of Data (SIGMOD '15)*, Melbourne, Australia  
> **Tài liệu đối chiếu:** [`SparkSQL_SIGMOD2015_RelationalDataProcessing.pdf`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/papers/01_spark_engine/SparkSQL_SIGMOD2015_RelationalDataProcessing.pdf) | [`SparkSQL_SIGMOD2015_VN.md`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/docs/reading_notes/SparkSQL_SIGMOD2015_VN.md)

---

## 1. TÓM TẮT ĐIỀU HÀNH (EXECUTIVE SUMMARY & BLUF)

> **Bản chất cốt lõi (Mental Model):**  
> Spark SQL (SIGMOD 2015) xóa bỏ sự chia cắt lịch sử giữa hai mô hình điện toán: **Lập trình quan hệ dạng khai báo (*Declarative Relational*)** và **Lập trình hàm thủ tục (*Imperative/Functional*)**.  
> 
> Thay vì coi SQL là một tầng ứng dụng độc lập bên ngoài (như Hive hay Shark), Spark SQL nhúng các toán tử quan hệ trực tiếp vào hệ thống kiểu của ngôn ngữ lập trình chủ (Scala, Java, Python) thông qua **DataFrame API**. Mọi thao tác tính toán đều được mô hình hóa thành một Cây cú pháp logic bất biến (**Immutable Logical Plan AST**), được tối ưu hóa toàn diện bằng bộ biên dịch quy tắc **Catalyst Optimizer** trước khi hạ tầng sinh mã máy (**Runtime Bytecode Generation**) biên dịch trực tiếp thành các tác vụ thực thi phân tán trên Spark RDD.

```
                    ┌────────────────────────────────────────────────────────┐
                    │               NGHỊCH LÝ XỬ LÝ DỮ LIỆU LỚN             │
                    └──────────────────────────┬─────────────────────────────┘
                                               │
              ┌────────────────────────────────┴────────────────────────────────┐
              ▼                                                                 ▼
    【 Thế giới Thủ tục (RDD) 】                                      【 Thế giới Quan hệ (SQL/Hive) 】
  • Linh hoạt, hỗ trợ ML/Graph/ETL.                               • Khai báo, trừu tượng hóa cao.
  • Đen tối với Optimizer (Hộp đen hàm ẩn).                       • Tự động tối ưu hóa (Pushdown, Pruning).
  • Lập trình viên phải tự tối ưu thủ công.                       • Cứng nhắc, không thể viết giải thuật lặp.
              │                                                                 │
              └────────────────────────┬────────────────────────────────────────┘
                                       ▼
                    ┌─────────────────────────────────────┐
                    │        SPARK SQL & CATALYST         │
                    │   • DataFrame: Lazy + Schema-aware  │
                    │   • Catalyst: Extensible Compiler   │
                    │   • Codegen: Phá vỡ rào cản JVM CPU │
                    └─────────────────────────────────────┘
```

---

## 2. BỐI CẢNH & ĐỘNG LỰC NGHIÊN CỨU (PROBLEM FORMULATION)

### 2.1 Rào cản của kỷ nguyên MapReduce & RDD nguyên bản
Trong giai đoạn đầu của xử lý dữ liệu lớn (Hadoop MapReduce, Spark RDD sơ khai):
1. **Lập trình viên phải đóng vai trò bộ tối ưu hóa (Manual Optimization):** Để một tác vụ RDD chạy nhanh, kỹ sư phải tự quyết định thứ tự thực hiện `filter` trước hay sau `join`, tự quyết định phân vùng (`partitionBy`), và tự quản lý bộ nhớ đệm.
2. **Hộp đen hàm ẩn (Opaque Closures):** Khi người dùng viết `rdd.filter(x => x.age > 21)`, Spark Core chỉ nhìn thấy một con trỏ hàm ẩn danh Java/Scala (`Function1`). Spark không hề biết bên trong hàm đó đang đọc trường nào, có thể đẩy điều kiện lọc xuống đĩa hay không, dẫn đến việc phải nạp toàn bộ bản ghi vào RAM rồi mới kiểm tra.

### 2.2 Sự thất bại và giới hạn của Shark (CIDR 2013)
Trước Spark SQL, nhóm tác giả tại AMPLab từng phát triển **Shark** (SQL on Spark thế hệ 1) bằng cách đặt Apache Hive trên Spark RDD:
* **Sự cồng kềnh của Hive Parser:** Shark phụ thuộc hoàn toàn vào Hive Metastore và Hive Query Compiler vốn được thiết kế cho MapReduce. Việc mở rộng hoặc thêm các kiểu dữ liệu mới vô cùng phức tạp.
* **Overhead của đối tượng JVM:** Dữ liệu trung gian trong Shark vẫn bị bao bọc bởi các đối tượng Java Heap cồng kềnh, gây áp lực nghẽn cổ chai thu gom rác (**Garbage Collection - GC pause**).
* **Sự đứt gãy giữa SQL và Code thủ tục:** Người dùng không thể gọi một hàm SQL lồng bên trong một pipeline Machine Learning hay Graph một cách tự nhiên.

---

## 3. KIẾN TRÚC TỔNG THỂ CỦA SPARK SQL (SYSTEM ARCHITECTURE)

Spark SQL được thiết kế với kiến trúc phân tầng chặt chẽ, nơi mọi giao diện người dùng (SQL Query, HiveQL, DataFrame DSL trong Scala/Python/Java) đều quy về một cấu trúc dữ liệu thống nhất:

```mermaid
flowchart TD
    subgraph Client["1. Giao diện Đầu vào (Client Interfaces)"]
        SQL["SQL / HiveQL Parser"]
        DSL["DataFrame API (Scala/Java/Python)"]
    end

    subgraph CatalystCore["2. Bộ Tối Ưu Hóa Catalyst (Catalyst Tree Framework)"]
        UP["Unresolved Logical Plan"]
        Catalog["Catalog / Metastore"]
        RLP["Resolved Logical Plan"]
        OLP["Optimized Logical Plan"]
        PP["Physical Plans"]
        Cost["Cost Model (Broadcast Selection)"]
        SPP["Selected Physical Plan"]
        Codegen["Code Generation (Quasiquotes)"]

        UP -->|Analysis Phase| RLP
        Catalog -.->|Schema & Table Resolution| RLP
        RLP -->|Logical Optimization Rules| OLP
        OLP -->|Physical Planning Strategies| PP
        PP -->|Cost Evaluation| Cost
        Cost --> SPP
        SPP -->|Bytecode Codegen| Codegen
    end

    subgraph Backend["3. Tầng Thực Thi Phân Tán (Spark Core)"]
        Codegen --> RDD["RDDs of InternalRow / Bytecode Execution"]
        RDD --> Workers["Distributed Cluster Workers"]
    end

    SQL --> UP
    DSL --> UP
```

### 3.1 Cốt lõi của DataFrame: Kế hoạch Logic Trì Hoãn (Lazy Logical Plan)
* Khác với `data.frame` trong R hay `pandas.DataFrame` trong Python (vốn thực thi tính toán ngay lập tức trên bộ nhớ RAM cục bộ), **DataFrame trong Spark SQL thực chất là một lớp vỏ bọc quanh một Kế hoạch Logic (`LogicalPlan`) chưa thực thi**.
* Chỉ khi người dùng gọi một hành động đầu ra (**Action** như `.collect()`, `.count()`, `.save()`), toàn bộ cây kế hoạch mới được chuyển giao cho Catalyst biên dịch và thực thi.

---

## 4. GIẢI PHẪU 4 PHA BIÊN DỊCH CỦA BỘ TỐI ƯU HÓA CATALYST

Catalyst được xây dựng hoàn toàn dựa trên mô hình biến đổi cây đại số trừu tượng (**Tree Transformation Framework**) bằng ngôn ngữ Scala.

```
       [AST] Unresolved Plan
                 │
                 ▼  (1) Analysis (Catalog, Type Coercion)
       [AST] Resolved Plan
                 │
                 ▼  (2) Logical Optimization (Pushdown, Pruning)
       [AST] Optimized Logical Plan
                 │
                 ▼  (3) Physical Planning (Strategies + Cost Model)
       [AST] Physical Plan
                 │
                 ▼  (4) Code Generation (Scala Quasiquotes)
       [JVM Bytecode] Executable Java Bytecode
```

### 4.1 Pha 1: Phân tích cú pháp & Phân giải ngữ nghĩa (Analysis)
* **Đầu vào:** `Unresolved Logical Plan` chứa các chuỗi ký tự chưa xác định (ví dụ: cột `"age"`, bảng `"users"`).
* **Cơ chế:** Catalyst sử dụng `Catalog` (in-memory catalog hoặc Hive Metastore) để:
  1. Tra cứu bảng và lược đồ tương ứng.
  2. Ánh xạ các tên thuộc tính vào các cột cụ thể do toán tử con cung cấp.
  3. Gán một định danh duy nhất không trùng lặp (**ExprId**) cho từng thuộc tính (đảm bảo an toàn khi self-join).
  4. Thực hiện ép kiểu tương thích (**Type Coercion**), ví dụ: nếu so sánh `int > double`, Catalyst tự động chèn toán tử `Cast`.
* **Đầu ra:** `Resolved Logical Plan`.

### 4.2 Pha 2: Tối ưu hóa Logic (Logical Optimization)
Pha này áp dụng tập hợp các quy tắc đại số quan hệ chuẩn mực theo phương pháp tiếp cận dựa trên luật (**Rule-Based Optimization - RBO**):

| Tên Luật (Rule) | Cơ chế biến đổi trên Cây AST | Lợi ích hiệu năng |
| :--- | :--- | :--- |
| **Predicate Pushdown** | `Filter(Join(A, B))` $\to$ `Join(Filter(A), Filter(B))` | Lọc dữ liệu thô ngay tại nguồn đọc, giảm tải mạng Shuffle và RAM. |
| **Column Pruning** | `Project(cols, Scan(all_cols))` $\to$ `Scan(cols)` | Giảm lượng dữ liệu đọc từ đĩa đối với các định dạng cột (Parquet/ORC). |
| **Constant Folding** | `Add(Literal(1), Literal(2))` $\to$ `Literal(3)` | Tính trước hằng số tại thời điểm compile, giảm tải tính lặp trong vòng lặp dữ liệu. |
| **Null Propagation** | `Add(x, Literal(null))` $\to$ `Literal(null)` | Bỏ qua việc tính toán các biểu thức khi biết chắc kết quả là NULL. |
| **Boolean Simplification** | `And(x, Literal(true))` $\to$ `x` | Đơn giản hóa cấu trúc cây điều kiện rẽ nhánh. |

### 4.3 Pha 3: Lập kế hoạch vật lý & Mô hình chi phí (Physical Planning)
* Một Kế hoạch Logic có thể tương ứng với nhiều Kế hoạch Vật lý khả thi.
* Catalyst sử dụng một tập các chiến lược (**Strategies**) để ánh xạ các toán tử logic sang các toán tử thực thi vật lý:
  - `LogicalJoin` có thể được ánh xạ thành: `BroadcastHashJoinExec`, `ShuffledHashJoinExec`, hoặc `SortMergeJoinExec`.
* **Cost-Based Optimization (CBO) sơ khởi:** Catalyst đánh giá kích thước dữ liệu (table size). Nếu một trong hai bảng tham gia phép nối nhỏ hơn ngưỡng định trước (`spark.sql.autoBroadcastJoinThreshold`, mặc định 10MB), Catalyst tự động chọn **Broadcast Hash Join**:
  $$\text{Cost}(\text{BroadcastJoin}) = \mathcal{O}(|R| + |S|) \ll \text{Cost}(\text{ShuffleJoin}) = \mathcal{O}(|R| \log |R| + |S| \log |S| + \text{Network Shuffle})$$

### 4.4 Pha 4: Sinh mã máy thực thi (Code Generation qua Quasiquotes)
* **Nghẽn cổ chai CPU:** Trên dữ liệu trong bộ nhớ (In-memory computing), tốc độ không còn bị nghẽn bởi đĩa mà bị nghẽn bởi CPU. Mô hình thông dịch truyền thống (**Volcano Iterator Model**) gọi hàm `next()` liên tục trên từng dòng dữ liệu, gây ra:
  1. Hàng tỷ lời gọi hàm ảo (**Virtual Function Calls**).
  2. Dữ liệu bị ghi tạm ra bộ nhớ đệm CPU L1/L2 liên tục thay vì nằm trên thanh ghi (**Registers**).
  3. Trình biên dịch JIT không thể tối ưu hóa rẽ nhánh (Branch Misprediction).
* **Giải pháp Quasiquotes:** Catalyst chuyển đổi các cây biểu thức thành cây cú pháp trừu tượng Scala AST tại runtime bằng cú pháp nội suy:
  ```scala
  // Trích lược cơ chế sinh mã trong bài báo
  def compile(node: Node): AST = node match {
    case Literal(value) => q"$value"
    case Attribute(name) => q"row.get($name)"
    case Add(left, right) => q"${compile(left)} + ${compile(right)}"
  }
  ```
  Mã này sau đó được cấp cho trình biên dịch Scala Toolbox để dịch thẳng ra Java Bytecode, chạy với tốc độ tương đương mã Java được viết tay bởi chuyên gia.

---

## 5. CƠ CHẾ NỀN TẢNG: TREES, RULES & FIXED-POINT CONVERGENCE

### 5.1 Cấu trúc Cây bất biến (Immutable TreeNode)
Mọi thành phần trong Catalyst (toán tử quan hệ, biểu thức số học, kiểu dữ liệu) đều kế thừa từ lớp trừu tượng `TreeNode`. Tính bất biến (**Immutability**) đảm bảo an toàn tuyệt đối khi phân tích đa luồng và cho phép truy vết lịch sử biến đổi dễ dàng mà không gây tác dụng phụ (**Side Effects**).

### 5.2 Phương thức Biến đổi Cây (Transform & Pattern Matching)
`TreeNode` cung cấp phương thức `transform` nhận vào một hàm từng phần (`PartialFunction[TreeNode, TreeNode]`):

```scala
// Mẫu biến đổi tối ưu hóa kiểu số Decimal rút gọn từ bài báo
object DecimalAggregates extends Rule[LogicalPlan] {
  val MAX_LONG_DIGITS = 18
  def apply(plan: LogicalPlan): LogicalPlan = plan transformAllExpressions {
    case Sum(e @ DecimalType.Expression(prec, scale)) if prec + 10 <= MAX_LONG_DIGITS =>
      MakeDecimal(Sum(LongValue(e)), prec + 10, scale)
  }
}
```

### 5.3 Sự hội tụ điểm dừng (Fixed-Point Convergence)
Các luật trong Catalyst được gom nhóm thành các **Batch**. Mỗi Batch được thực thi lặp đi lặp lại thông qua `RuleExecutor`:

$$\text{Apply}: T_{0} \xrightarrow{\text{Rules}} T_{1} \xrightarrow{\text{Rules}} T_{2} \dots \xrightarrow{\text{Rules}} T_{k}$$

* **Điều kiện dừng (Stopping Criteria):**  
  Quá trình dừng lại khi đạt điểm bất động: $T_{k+1} == T_k$ (cây không còn thay đổi sau khi áp dụng toàn bộ luật trong batch) hoặc khi chạm ngưỡng số lần lặp tối đa `maxIterations`.
* **Đặc tính:** Giúp các luật được viết độc lập, đơn giản, cục bộ nhưng khi kết hợp lại sẽ tạo ra tác động tối ưu toàn cục.

---

## 6. CÁC TÍNH NĂNG MỞ RỘNG TIÊN TIẾN (ADVANCED FEATURES)

### 6.1 Tự động suy luận lược đồ cho JSON (Single-Pass Schema Inference)
Thay vì bắt buộc người dùng định nghĩa DDL thủ công, Spark SQL cung cấp thuật toán suy luận Schema tự động trong **1 lượt quét duy nhất**:
* Mỗi bản ghi JSON cục bộ được ánh xạ thành một cây kiểu dữ liệu.
* Thuật toán sử dụng hàm hợp nhất dàn kiểu (**Most-Specific Supertype Function**):
  $$\text{Lattice: } \text{INT} \sqsubset \text{LONG} \sqsubset \text{DECIMAL} \sqsubset \text{FLOAT} \sqsubset \text{STRING}$$
* Quá trình này được thực hiện phân tán thông qua toán tử `reduce` cục bộ trên từng Worker trước khi gửi về Driver, triệt tiêu tối đa chi phí truyền thông tin mạng.

### 6.2 Hệ thống phân tầng Data Source API
Spark SQL mở ra cơ chế liên kết dữ liệu đa nguồn (**Query Federation**), cho phép thực hiện phép Join giữa JSON trên S3/HDFS, bảng trong Hive và bảng quan hệ trong MySQL/PostgreSQL thông qua JDBC:

```
                  ┌─────────────────────────────────────┐
                  │          BaseRelation               │
                  └──────────────────┬──────────────────┘
                                     │
         ┌───────────────────────────┼───────────────────────────┐
         ▼                           ▼                           ▼
   【 TableScan 】             【 PrunedScan 】       【 PrunedFilteredScan 】
Quét toàn bộ bản ghi.     Chỉ đọc các cột cần thiết.  Đẩy bộ lọc điều kiện (Filter)
                          (Tối ưu cho Columnar).      xuống tận Storage Engine.
```

### 6.3 Kiểu dữ liệu tự định nghĩa (UDT) cho Machine Learning
Nhằm hỗ trợ MLlib, Catalyst cung cấp interface `UserDefinedType[T]`:
* Cho phép ánh xạ một đối tượng phức tạp như `Vector` thành cấu trúc `StructType(values: Array[Double], type: Byte)`.
* Dữ liệu vector được lưu trữ nhị phân nén theo cột trong bộ nhớ, cho phép các giải thuật hồi quy (Logistic Regression) hay gom cụm (K-Means) thao tác trực tiếp trên DataFrame mà không cần chuyển đổi đối tượng.

---

## 7. ĐỐI CHIẾU THỰC NGHIỆM & PHÂN TÍCH HIỆU NĂNG

Bài báo đánh giá hiệu năng Spark SQL trên tập truy vấn chuẩn **Big Data Benchmark** (do UC Berkeley công bố):

```
Thời gian thực thi (Giây - Càng thấp càng tốt)
┌─────────────────┬───────────┬───────────┬─────────────┐
│ Truy vấn        │ Shark     │ Impala    │ Spark SQL   │
├─────────────────┼───────────┼───────────┼─────────────┤
│ 1a: Scan đơn    │ 1.8 s     │ 1.6 s     │ 1.5 s       │
│ 2a: Aggregation │ 4.5 s     │ 2.1 s     │ 2.3 s       │
│ 3a: Join        │ 28.0 s    │ 18.0 s    │ 16.5 s      │
│ 4: UDF Pipeline │ 110.0 s   │ N/A       │ 22.0 s      │
└─────────────────┴───────────┴───────────┴─────────────┘
```

### Phân tích nguyên nhân chênh lệch hiệu năng:
1. **So với Shark:** Spark SQL nhanh hơn từ $2\times$ đến $5\times$. Shark bị thắt nút cổ chai ở tầng sinh đối tượng trung gian của Hive SerDe và không có cơ chế Constant Folding / Pushdown mạnh mẽ như Catalyst.
2. **So với RDD thô trong Python (PySpark):**
   * Trong tác vụ gom nhóm tổng hợp (Aggregation), DataFrame API chạy nhanh hơn **$10\times$** so với việc dùng `rdd.map().reduceByKey()` trong Python.
   * **Nguyên nhân cốt lõi:** PySpark RDD buộc phải đẩy dữ liệu qua IPC pipe sang tiến trình Python. Ngược lại, PySpark DataFrame chỉ gửi biểu thức AST; toàn bộ dữ liệu nhị phân nằm trong JVM và được tính toán bằng mã máy bytecode đã tối ưu.

---

## 8. TIẾN HÓA KIẾN TRÚC: TỪ QUASIQUOTES ĐẾN PROJECT TUNGSTEN & SPARK 4.X

Mặc dù bài báo SIGMOD 2015 đã đặt nền móng vĩ đại cho Spark SQL, kiến trúc của nó tiếp tục trải qua các cuộc cách mạng sâu sắc trong các phiên bản Spark kế tiếp:

```
[Spark 1.x (SIGMOD 2015)]         [Spark 2.x - 3.x]               [Spark 4.x (Hiện tại)]
• Scala Quasiquotes               • Project Tungsten              • Adaptive Query Execution (AQE)
• Expression-level Codegen        • Whole-Stage Codegen (WSCG)    • Dynamic Partition Pruning (DPP)
• JVM Object Rows on Heap         • UnsafeRow (Off-Heap Binary)   • Vectorized SIMD Codegen
```

### Tại sao Quasiquotes bị thay thế bởi Whole-Stage Code Generation (WSCG)?
1. **Rào cản giới hạn phương thức của JVM (64KB Method Limit):** Khi câu truy vấn có quá nhiều biểu thức phức tạp, Scala Quasiquotes sinh ra các phương thức Java vượt quá giới hạn 64KB bytecode của JVM spec, khiến trình biên dịch JIT từ chối tối ưu hóa (JIT bailing out).
2. **Xóa sổ hoàn toàn ranh giới giữa các toán tử (Operator Fusion):** Quasiquotes trong bài báo chủ yếu sinh mã cho từng biểu thức (`Add`, `Attribute`). Project Tungsten trong Spark 2.x gộp toàn bộ một Stage gồm `Scan -> Filter -> Project -> Aggregate` thành **một vòng lặp `while` nhị phân duy nhất**, giữ dữ liệu nằm trọn trong thanh ghi CPU (Registers) và L1 Cache.

---

## 9. MỐI LIÊN HỆ CHIẾN LƯỢC VỚI HỆ SINH THÁI CỦA LAB

Bản báo cáo này cung cấp chìa khóa giải thích trực tiếp cấu trúc mã nguồn của các dự án đang triển khai trong Lab:

### 9.1 GraphFrames (`repos/graphframes`)
* Trước Spark SQL, GraphX ([`GraphX_OSDI2014_DistributedGraphSystem.pdf`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/papers/03_graph_processing/GraphX_OSDI2014_DistributedGraphSystem.pdf)) xây dựng đồ thị trên RDD và bảng định tuyến (Routing Tables) rất phức tạp.
* **GraphFrames chuyển hóa toàn bộ đồ thị thành 2 DataFrames:** đỉnh (`vertices`) và cạnh (`edges`). Toàn bộ các thuật toán cốt lõi như PageRank, Connected Components, và đặc biệt là **Motif Finding** (tìm kiếm mẫu đồ thị con) được quy đổi thành một chuỗi các phép toán `DataFrame.join()` và `DataFrame.filter()`. Nhờ đó, GraphFrames tự động hưởng lợi $100\%$ từ các quy tắc tối ưu hóa và sinh mã của Catalyst mà không cần tự xây dựng optimizer riêng!

### 9.2 Titian (`repos/titian-spark-provenance`) vs. PRISM (`repos/prism-spark-provenance`)
* **Titian (VLDB 2016):** Xây dựng bằng cách fork trực tiếp Spark 1.2.1, can thiệp vào tầng `RDD.iterator()` để đánh số `currentInputId`.
  * *Hạn chế chí mạng:* Khi Spark SQL và Project Tungsten xuất hiện, ranh giới Iterator bị xóa sổ bởi Whole-Stage Codegen. Dữ liệu không còn là đối tượng Java mà là con trỏ bộ nhớ `UnsafeRow`. Do đó Titian bị "tuyệt chủng" trên Spark hiện đại.
* **PRISM (SoCC 2026):** Rút kinh nghiệm từ sự sụp đổ của Titian, PRISM không can thiệp vào tầng RDD thô, mà **nhúng thẳng vào Catalyst Optimizer**:
  * Đưa toán tử `TapExec` vào Kế hoạch Vật lý (`SparkPlan`).
  * Sử dụng Catalyst Rules để viết lại cây AST trước khi sinh mã.
  * Đây chính là minh chứng sống cho tuyên bố trong bài báo SIGMOD 2015: *"Catalyst là một bộ tối ưu hóa mở rộng cao, cho phép các nhóm nghiên cứu dễ dàng bổ sung các khả năng mới vào hệ thống mà không cần sửa đổi nhân Spark Core."*

---

## 10. BẢN ĐỒ ÁNH XẠ PAPER ↔ SOURCE CODE APACHE SPARK

Dành cho việc tra cứu và đối chiếu mã nguồn trực tiếp trên [Apache Spark GitHub Repository](https://github.com/apache/spark):

| Khái niệm trong Paper (SIGMOD '15) | Module trong Apache Spark | Lớp đối tượng & Phương thức then chốt (Source Reference) |
| :--- | :--- | :--- |
| **Cấu trúc Cây AST** | `sql/catalyst` | `org.apache.spark.sql.catalyst.trees.TreeNode` (`transform`, `transformDown`, `transformUp`) |
| **Định nghĩa Biểu thức** | `sql/catalyst` | `org.apache.spark.sql.catalyst.expressions.Expression` (`eval`, `genCode`) |
| **Quy tắc Biến đổi** | `sql/catalyst` | `org.apache.spark.sql.catalyst.rules.Rule` (`apply(plan)`) |
| **Cơ chế Hội tụ Batch** | `sql/catalyst` | `org.apache.spark.sql.catalyst.rules.RuleExecutor` (`execute`, `Once`, `FixedPoint`) |
| **Pha Phân tích (Analysis)** | `sql/catalyst` | `org.apache.spark.sql.catalyst.analysis.Analyzer` (resolve relations, attributes, types) |
| **Tối ưu Logic (RBO)** | `sql/catalyst` | `org.apache.spark.sql.catalyst.optimizer.Optimizer` (`PushDownPredicates`, `ColumnPruning`) |
| **Chiến lược Lập kế hoạch** | `sql/core` | `org.apache.spark.sql.execution.SparkStrategies` (`JoinStrategy`, `BroadcastHashJoinExec`) |
| **Sinh mã máy (Codegen)** | `sql/core` | `org.apache.spark.sql.execution.WholeStageCodegenExec` (Hiện đại hóa từ Quasiquotes) |
| **Giao diện Data Source** | `sql/core` | `org.apache.spark.sql.sources.BaseRelation`, `TableScan`, `PrunedFilteredScan` |
| **Kiểu dữ liệu UDT** | `sql/catalyst` | `org.apache.spark.sql.types.UserDefinedType` (`serialize`, `deserialize`) |

---

## 11. BÀI HỌC THIẾT KẾ HỆ THỐNG (SYSTEM LESSONS)

1. **Declarative APIs Over Imperative APIs:**  
   Giao diện khai báo giải phóng lập trình viên khỏi gánh nặng tối ưu hóa phần cứng, mở đường cho hệ thống tự thích nghi (Adaptive Query Execution).
2. **Compiler-Centric Big Data Processing:**  
   Engine dữ liệu lớn hiện đại thực chất là một **trình biên dịch truy vấn phân tán**. Việc ứng dụng các kỹ thuật từ lý thuyết ngôn ngữ lập trình (Pattern Matching, Functional Immutability, AST Rewriting) giúp kiến trúc đơn giản hơn nhiều so với việc duy trì hàng triệu dòng code C++ tối ưu thủ công.
3. **Data Representation Dictates Speed:**  
   Trong kỷ nguyên điện toán bộ nhớ (In-memory), cấu trúc bố trí dữ liệu (Columnar, Byte-aligned Off-Heap) và việc triệt tiêu hàm ảo quan trọng hơn rất nhiều so với các tối ưu hóa thuật toán đơn thuần.
