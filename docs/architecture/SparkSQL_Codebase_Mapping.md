# BẢN ĐỒ ÁNH XẠ MÃ NGUỒN CHI TIẾT: PAPER (SIGMOD '15) ⟷ REPOSITORY (SPARK v1.3.0)

> **Kho mã nguồn gốc:** [`repos/spark-1.3.0/`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/)  
> **Git Tag:** `v1.3.0` (Commit: `4aaf48d46d13129f0f9bdafd771dd80fe568a7dc` — Ngày 05/03/2015)  
> **Bài báo khoa học đối chiếu:** *Spark SQL: Relational Data Processing in Spark* (SIGMOD '15)  
> **Nguyên tắc ánh xạ:** Ánh xạ 1-1 từng phần quan trọng trong bài báo với file mã nguồn, class, trait và dòng lệnh cụ thể.

---

## TỔNG QUAN CẤU TRÚC REPO SPARK 1.3.0 (MODULE SQL & CATALYST)

Mã nguồn được phân rã thành 3 module lõi trong cây thư mục của Apache Spark:
* [`sql/catalyst/`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/): Bộ tối ưu hóa quan hệ trừu tượng, độc lập với Spark Core. Chứa định nghĩa cây (`trees`), hệ thống kiểu (`types`), phân tích ngữ nghĩa (`analysis`), quy tắc tối ưu (`optimizer`), và sinh mã máy qua Quasiquotes (`expressions/codegen`).
* [`sql/core/`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/core/): Tầng thực thi vật lý trên cụm phân tán của Spark. Chứa `DataFrame API`, `SQLContext`, bộ lập lịch thực thi (`execution/SparkStrategies.scala`), các giải thuật Join (`execution/joins/`), lưu trữ nén theo cột (`columnar/`), và hệ thống giao tiếp đa nguồn (`sources/`).
* [`python/pyspark/sql/`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/python/pyspark/sql/): Lớp vỏ bọc PySpark DataFrame giúp loại bỏ IPC serialization bottleneck bằng cách chỉ gửi logic AST sang JVM.

---

## BẢNG ÁNH XẠ THEO TỪNG PHẦN CỦA BÀI BÁO (SECTION-BY-SECTION MAPPING)

```
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                              BẢN ĐỒ ÁNH XẠ: BÀI BÁO SIGMOD '15 ⟷ CODEBASE SPARK 1.3.0                  │
└───────────────────────────────────┬────────────────────────────────────────────────────────────────────┘
                                    │
    ┌───────────────────────────────┼───────────────────────────────┬────────────────────────────────────┐
    ▼                               ▼                               ▼                                    ▼
【 1. DataFrame API 】    【 2. Catalyst Core 】       【 3. Planning & Codegen 】   【 4. Advanced Features 】
• DataFrame.scala         • TreeNode.scala             • SparkStrategies.scala       • JsonRDD.scala (Schema)
• dataTypes.scala         • RuleExecutor.scala         • BroadcastHashJoin.scala     • interfaces.scala (Sources)
• InMemoryColumnar.scala  • Analyzer.scala             • CodeGenerator.scala         • VectorUDT.scala (MLlib)
• pyspark/dataframe.py    • Optimizer.scala            • GenerateProjection.scala    • Pipeline.scala (ML)
```

---

### NHÓM 1: GIAO DIỆN LẬP TRÌNH DATAFRAME API (SECTION 3)

#### 1.1 Trừu tượng hóa DataFrame & Đánh giá Trì hoãn (Section 3.1 & 3.4)
* **Khái niệm trong Paper:** DataFrame là một tập hợp phân tán các bản ghi có chung lược đồ (`schema`), bản chất là một vỏ bọc kế hoạch logic (`LogicalPlan`) chưa thực thi.
* **File mã nguồn:** [`sql/core/src/main/scala/org/apache/spark/sql/DataFrame.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/DataFrame.scala)
  * **Dòng 50-54:** Khởi tạo DataFrame bọc `LogicalPlan`:
    ```scala
    private[sql] object DataFrame {
      def apply(sqlContext: SQLContext, logicalPlan: LogicalPlan): DataFrame = {
        new DataFrame(sqlContext, logicalPlan)
      }
    }
    ```
  * **Dòng 80-95:** Lưu trữ thuộc tính `sqlContext` và `queryExecution`:
    ```scala
    class DataFrame private[sql](
        @transient val sqlContext: SQLContext,
        @transient val logicalPlan: LogicalPlan)
      extends Serializable {
      @transient protected[sql] val queryExecution = sqlContext.executePlan(logicalPlan)
    ```
  * **Dòng 413-435:** Các phép toán quan hệ trì hoãn (`select`, `filter`, `where`, `join`, `groupBy`) không hề tính toán ngay mà chỉ bọc cây logic cũ vào node mới (`Project`, `Filter`, `Join`):
    ```scala
    def filter(conditionExpr: String): DataFrame = {
      DataFrame(sqlContext, Filter(sqlContext.parseSql(conditionExpr), logicalPlan))
    }
    ```

#### 1.2 Mô hình Dữ liệu & Lược đồ Schema (Section 3.2)
* **Khái niệm trong Paper:** Hệ thống kiểu dữ liệu tĩnh và các kiểu phức hợp (`StructType`, `ArrayType`, `MapType`, `Row`).
* **File mã nguồn:**
  * [`sql/catalyst/src/main/scala/org/apache/spark/sql/types/dataTypes.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/types/dataTypes.scala)
    * `abstract class DataType`: Dòng 45.
    * `case class StructType(fields: Array[StructField])`: Dòng 403.
    * `case class StructField(name: String, dataType: DataType, nullable: Boolean)`: Dòng 357.
  * [`sql/catalyst/src/main/scala/org/apache/spark/sql/Row.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/Row.scala)
    * Định nghĩa interface `Row` truy xuất phần tử theo chỉ số và kiểu (`getInt`, `getString`, `getAs`).

#### 1.3 Tương tác với Dữ liệu Native RDD & Reflection (Section 3.5)
* **Khái niệm trong Paper:** Tự động suy luận schema từ Scala Case Class, JavaBeans hoặc đối tượng Python thông qua cơ chế reflection.
* **File mã nguồn:**
  * [`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/ScalaReflection.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/ScalaReflection.scala)
    * **Dòng 130-165:** `schemaFor[T: TypeTag]`: Tự động trích xuất cấu trúc trường từ Scala Case Class để sinh ra `StructType`.
  * [`python/pyspark/sql/context.py`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/python/pyspark/sql/context.py)
    * **Dòng 260-310:** `_infer_schema(rdd, sampling_ratio)`: Lấy mẫu các dictionary/tuple Python để suy luận lược đồ.
  * [`python/pyspark/sql/dataframe.py`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/python/pyspark/sql/dataframe.py)
    * Bọc đối tượng `_jdf` (Java DataFrame của JVM) thông qua cổng Py4J, không serialize dữ liệu qua socket.

#### 1.4 Lưu trữ Dữ liệu Dạng Cột Trong Bộ Nhớ RAM & Nén (Section 3.6)
* **Khái niệm trong Paper:** Thay vì lưu Java Object cồng kềnh, Spark SQL nén dữ liệu theo cột, tự động chọn giải thuật nén như RLE hay Dictionary.
* **File mã nguồn:**
  * [`sql/core/src/main/scala/org/apache/spark/sql/columnar/InMemoryColumnarTableScan.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/columnar/InMemoryColumnarTableScan.scala)
    * **Dòng 100-140:** Quét dữ liệu từ các khối cột nhị phân (`ByteBuffer`) nạp sẵn trong bộ nhớ.
  * [`sql/core/src/main/scala/org/apache/spark/sql/columnar/compression/compressionSchemes.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/columnar/compression/compressionSchemes.scala)
    * **Dòng 33:** `PassThrough` (không nén).
    * **Dòng 69:** `RunLengthEncoding` (nén các giá trị lặp liên tiếp).
    * **Dòng 176:** `DictionaryEncoding` (nén từ điển cho chuỗi lặp lại nhiều lần).
    * **Dòng 291:** `BooleanBitSet` (nén 8 giá trị boolean vào 1 byte).
    * **Dòng 380 & 459:** `IntDelta`, `LongDelta` (nén hiệu số giữa các số nguyên liền kề).

---

### NHÓM 2: KHUNG BIẾN ĐỔI CÂY VÀ QUY TẮC CỦA CATALYST (SECTION 4.1 & 4.2)

#### 2.1 Cấu trúc Cây Bất biến (Section 4.1)
* **Khái niệm trong Paper:** Cây cú pháp logic được tạo bởi các `TreeNode`. Bất biến (`Immutable`), hỗ trợ các phép duyệt đệ quy.
* **File mã nguồn:** [`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/trees/TreeNode.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/trees/TreeNode.scala)
  * **Dòng 48:** Khởi tạo lớp trừu tượng `abstract class TreeNode[BaseType <: TreeNode[BaseType]]`.
  * **Dòng 176-196:** Phương thức `transform` và `transformDown`:
    ```scala
    def transform(rule: PartialFunction[BaseType, BaseType]): BaseType = {
      transformDown(rule)
    }
    def transformDown(rule: PartialFunction[BaseType, BaseType]): BaseType = {
      val afterRule = CurrentOrigin.withOrigin(origin) {
        rule.applyOrElse(this, identity[BaseType])
      }
      if (this fastEquals afterRule) {
        transformChildrenDown(rule)
      } else {
        afterRule.transformChildrenDown(rule)
      }
    }
    ```
  * **Dòng 203-225:** `transformChildrenDown`: Duyệt các con bằng Scala `productIterator` và chỉ copy khi có con thay đổi (`fastEquals`) nhằm triệt tiêu tối đa chi phí Garbage Collection (GC Churn).

#### 2.2 Cơ chế Quy tắc (Rules) & Sự Hội tụ Điểm dừng (Section 4.2)
* **Khái niệm trong Paper:** Gom các Rule vào từng Batch, chạy lặp cho đến khi cây không còn thay đổi (`Fixed-point`).
* **File mã nguồn:**
  * [`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/rules/Rule.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/rules/Rule.scala)
    * `abstract class Rule[TreeType <: TreeNode[_]]`: Nhận cây vào và trả về cây mới (`def apply(plan: TreeType): TreeType`).
  * [`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/rules/RuleExecutor.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/rules/RuleExecutor.scala)
    * **Dòng 25-34:** Định nghĩa chiến lược thực thi:
      ```scala
      abstract class Strategy { def maxIterations: Int }
      case object Once extends Strategy { val maxIterations = 1 }
      case class FixedPoint(maxIterations: Int) extends Strategy
      ```
    * **Dòng 46-75:** Vòng lặp `while (continue)` kiểm tra điểm dừng:
      ```scala
      while (continue) {
        curPlan = batch.rules.foldLeft(curPlan) { (plan, rule) => rule(plan) }
        iteration += 1
        if (iteration > batch.strategy.maxIterations) continue = false
        if (curPlan.fastEquals(lastPlan)) {
          logTrace(s"Fixed point reached for batch ${batch.name} after ${iteration - 1} iterations.")
          continue = false
        }
        lastPlan = curPlan
      }
      ```

---

### NHÓM 3: 4 GIAI ĐOẠN BIÊN DỊCH CỦA CATALYST (SECTION 4.3)

#### 3.1 Pha Phân tích Ngữ nghĩa (Section 4.3.1 - Analysis)
* **Khái niệm trong Paper:** Phân giải tên cột, tra cứu bảng trong Catalog, gán ExprId và thực hiện ép kiểu tương thích.
* **File mã nguồn:** [`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala)
  * **Dòng 55-70:** Danh sách Batch và Rule trong pha phân giải:
    ```scala
    lazy val batches: Seq[Batch] = Seq(
      Batch("Resolution", fixedPoint,
        ResolveRelations ::
        ResolveReferences ::
        ResolveGroupingAnalytics ::
        ResolveSortReferences ::
        ResolveFunctions ::
        GlobalAggregates ::
        typeCoercionRules ++
        extendedResolutionRules : _*),
      Batch("Remove SubQueries", fixedPoint, EliminateSubQueries)
    )
    ```
  * **Dòng 100-140:** `ResolveRelations`: Tra cứu bảng trong Catalog và biến đổi `UnresolvedRelation` thành node bảng thực tế.
  * **Dòng 150-180:** `ResolveReferences`: Ánh xạ các chuỗi tên cột vào thuộc tính (`AttributeReference`) kèm ID định danh duy nhất (`ExprId`).
* **Ép kiểu dữ liệu (Type Coercion):** [`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/HiveTypeCoercion.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/HiveTypeCoercion.scala)
  * Chứa các quy tắc tự động thêm phép `Cast` khi so sánh các kiểu dữ liệu khác nhau (ví dụ: `int` so với `double`).

#### 3.2 Pha Tối ưu hóa Logic (Section 4.3.2 - Logical Optimization)
* **Khái niệm trong Paper:** Áp dụng các luật RBO chuẩn mực (Predicate Pushdown, Projection Pruning, Constant Folding, Decimal Aggregates).
* **File mã nguồn:** [`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala)
  * **Dòng 34-56:** Tổ chức các Batch tối ưu hóa chạy đến `FixedPoint(100)`:
    * `Batch("ConstantFolding")`: `NullPropagation`, `ConstantFolding`, `LikeSimplification`, `BooleanSimplification`, `SimplifyFilters`, `SimplifyCasts`.
    * `Batch("Decimal Optimizations")`: `DecimalAggregates`.
    * `Batch("Filter Pushdown")`: `UnionPushdown`, `CombineFilters`, `PushPredicateThroughProject`, `PushPredicateThroughJoin`, `ColumnPruning`.
  * **Dòng 634-649:** Đoạn mã mẫu tối ưu phép tính `DecimalAggregates` được trích dẫn trực tiếp trong bài báo:
    ```scala
    object DecimalAggregates extends Rule[LogicalPlan] {
      val MAX_LONG_DIGITS = 18
      def apply(plan: LogicalPlan): LogicalPlan = plan transformAllExpressions {
        case Sum(e @ DecimalType.Expression(prec, scale)) if prec + 10 <= MAX_LONG_DIGITS =>
          MakeDecimal(Sum(UnscaledValue(e)), prec + 10, scale)
      }
    }
    ```
  * **Dòng 480-530:** `PushPredicateThroughJoin`: Đẩy biểu thức lọc qua phép Join để giảm lượng dữ liệu trước khi ghép cặp.

#### 3.3 Pha Lập kế hoạch Vật lý (Section 4.3.3 - Physical Planning)
* **Khái niệm trong Paper:** Chuyển đổi Logical Plan sang Physical Plan sử dụng chiến lược (Strategies) và chọn Broadcast Hash Join dựa trên Cost Model kích thước bảng.
* **File mã nguồn:**
  * [`sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala)
    * **Dòng 68-106:** `object HashJoin extends Strategy`:
      Kiểm tra ngưỡng kích thước vật lý `autoBroadcastJoinThreshold` (mặc định 10MB) để chọn giải thuật:
      ```scala
      case ExtractEquiJoinKeys(Inner, leftKeys, rightKeys, condition, left, right)
        if sqlContext.conf.autoBroadcastJoinThreshold > 0 &&
           right.statistics.sizeInBytes <= sqlContext.conf.autoBroadcastJoinThreshold =>
        makeBroadcastHashJoin(leftKeys, rightKeys, left, right, condition, joins.BuildRight)
      ```
  * [`sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoin.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoin.scala)
    * Hiện thực hóa phép nối phát sóng: Bảng nhỏ được tải vào bộ nhớ đệm băm (`HashedRelation`) và broadcast qua mạng tới tất cả Worker bằng cơ chế BitTorrent của Spark Core.

#### 3.4 Pha Sinh Mã Máy Thực thi qua Quasiquotes (Section 4.3.4 - Code Generation)
* **Khái niệm trong Paper:** Sinh bytecode Java tại thời điểm chạy bằng Scala Quasiquotes để xóa bỏ chi phí lời gọi hàm ảo của Volcano Iterator.
* **File mã nguồn:**
  * [`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/CodeGenerator.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/CodeGenerator.scala)
    * **Dòng 42-45:** Khởi tạo compiler ToolBox của Scala:
      ```scala
      import scala.tools.reflect.ToolBox
      protected val toolBox = runtimeMirror(getClass.getClassLoader).mkToolBox()
      ```
  * [`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/GenerateProjection.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/GenerateProjection.scala)
    * **Dòng 40-70:** Xây dựng Scala AST bằng cú pháp Quasiquotes (`q"..."`):
      ```scala
      val tupleLength = ru.Literal(Constant(expressions.length))
      val lengthDef = q"final val length = $tupleLength"
      ```
  * [`sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/GeneratePredicate.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/GeneratePredicate.scala)
    * Sinh mã bytecode chuyên biệt cho các biểu thức điều kiện lọc (`Filter`).

---

### NHÓM 4: CÁC TÍNH NĂNG MỞ RỘNG TIÊN TIẾN (SECTION 4.4 & 5)

#### 4.1 Hệ thống Phân tầng Data Source API (Section 4.4.1)
* **Khái niệm trong Paper:** Cung cấp 4 interface (`TableScan`, `PrunedScan`, `PrunedFilteredScan`, `CatalystScan`) để tích hợp và đẩy toán tử xuống nguồn ngoài.
* **File mã nguồn:** [`sql/core/src/main/scala/org/apache/spark/sql/sources/interfaces.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/sources/interfaces.scala)
  * **Dòng 40:** `trait RelationProvider`: Điểm vào khởi tạo quan hệ `createRelation(...)`.
  * **Dòng 114:** `abstract class BaseRelation`: Khai báo schema và dung lượng ước lượng.
  * **Dòng 136:** `trait TableScan`: Yêu cầu trả về toàn bộ dữ liệu `buildScan(): RDD[Row]`.
  * **Dòng 146:** `trait PrunedScan`: Nhận danh sách cột để cắt tỉa `buildScan(requiredColumns: Array[String])`.
  * **Dòng 160:** `trait PrunedFilteredScan`: Nhận cột và mảng bộ lọc `buildScan(requiredColumns: Array[String], filters: Array[Filter])`.
  * **Dòng 194:** `trait CatalystScan`: Nhận toàn bộ cây biểu thức Catalyst `buildScan(requiredColumns: Seq[Attribute], filters: Seq[Expression])`.
* **Hiện thực hóa cụ thể:**
  * **JDBC Pushdown:** [`sql/core/src/main/scala/org/apache/spark/sql/jdbc/JDBCRelation.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/jdbc/JDBCRelation.scala)
  * **Parquet Pushdown:** [`sql/core/src/main/scala/org/apache/spark/sql/parquet/ParquetTableOperations.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/parquet/ParquetTableOperations.scala)

#### 4.2 Kiểu Dữ Liệu Tự Định Nghĩa - User-Defined Types (Section 4.4.2)
* **Khái niệm trong Paper:** Cho phép đăng ký các kiểu phức tạp (như Vector) bằng cách ánh xạ hai chiều sang `StructType` của Catalyst.
* **File mã nguồn:**
  * [`sql/catalyst/src/main/scala/org/apache/spark/sql/types/dataTypes.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/types/dataTypes.scala)
    * **Dòng 1179-1200:** `abstract class UserDefinedType[UserType] extends DataType with Serializable`:
      ```scala
      def sqlType: DataType
      def serialize(obj: Any): Any
      def deserialize(datum: Any): UserType
      ```

#### 4.3 Suy luận Lược đồ Schema cho JSON trong Một lượt quét (Section 5.1)
* **Khái niệm trong Paper:** Tự động phát hiện schema từ tệp JSON bán cấu trúc bằng toán tử `reduce` cục bộ với hàm tìm kiểu cha hẹp nhất (`most-specific supertype`).
* **File mã nguồn:** [`sql/core/src/main/scala/org/apache/spark/sql/json/JsonRDD.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/json/JsonRDD.scala)
  * **Dòng 50-68:** Quét và gom nhóm các cặp khóa-kiểu dữ liệu qua `reduce`:
    ```scala
    val dataType = typeSet.map { case (_, dataType) => dataType }
      .reduce((type1: DataType, type2: DataType) => compatibleType(type1, type2))
    ```
  * **Dòng 152-177:** Hàm dàn kiểu tương thích `compatibleType`:
    Áp dụng quy tắc dàn kiểu tự động: $\text{INT} \to \text{LONG} \to \text{DECIMAL} \to \text{FLOAT} \to \text{STRING}$.

#### 4.4 Tích hợp Thư viện Học máy MLlib (Section 5.2)
* **Khái niệm trong Paper:** MLlib tái cấu trúc sang sử dụng DataFrame Pipeline; sử dụng `VectorUDT` để lưu vector đặc trưng trong DataFrame.
* **File mã nguồn:**
  * [`mllib/src/main/scala/org/apache/spark/mllib/linalg/Vectors.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/mllib/src/main/scala/org/apache/spark/mllib/linalg/Vectors.scala)
    * **Dòng 40 & 122:** Khai báo annotation `@SQLUserDefinedType` và hiện thực `class VectorUDT extends UserDefinedType[Vector]`.
  * [`mllib/src/main/scala/org/apache/spark/ml/Pipeline.scala`](file:///Users/quandkh/Documents/Research%20Hub/spark_learning/repos/spark-1.3.0/mllib/src/main/scala/org/apache/spark/ml/Pipeline.scala)
    * Xây dựng pipeline học máy nhận và trả về các cột DataFrame có kiểu dữ liệu do Catalyst quản lý.

---

## TỔNG KẾT BẢN ĐỒ ÁNH XẠ MÃ NGUỒN

| Mục trong Bài Báo SIGMOD '15 | Class / Trait Cốt Lõi | Đường dẫn File trong `repos/spark-1.3.0/` |
| :--- | :--- | :--- |
| **Section 3.1: DataFrame API** | `DataFrame` | `sql/core/.../org/apache/spark/sql/DataFrame.scala` |
| **Section 3.2: Data Model** | `StructType`, `DataType` | `sql/catalyst/.../org/apache/spark/sql/types/dataTypes.scala` |
| **Section 3.5: RDD Reflection** | `ScalaReflection` | `sql/catalyst/.../org/apache/spark/sql/catalyst/ScalaReflection.scala` |
| **Section 3.6: Columnar Cache** | `InMemoryColumnarTableScan` | `sql/core/.../org/apache/spark/sql/columnar/InMemoryColumnarTableScan.scala` |
| **Section 4.1: Trees** | `TreeNode` | `sql/catalyst/.../org/apache/spark/sql/catalyst/trees/TreeNode.scala` |
| **Section 4.2: Rules & Fixed-point** | `RuleExecutor`, `FixedPoint` | `sql/catalyst/.../org/apache/spark/sql/catalyst/rules/RuleExecutor.scala` |
| **Section 4.3.1: Analysis** | `Analyzer`, `Catalog` | `sql/catalyst/.../org/apache/spark/sql/catalyst/analysis/Analyzer.scala` |
| **Section 4.3.2: Logical Optimization** | `Optimizer`, `DecimalAggregates` | `sql/catalyst/.../org/apache/spark/sql/catalyst/optimizer/Optimizer.scala` |
| **Section 4.3.3: Physical Planning** | `SparkStrategies`, `BroadcastHashJoin` | `sql/core/.../org/apache/spark/sql/execution/SparkStrategies.scala` |
| **Section 4.3.4: Code Generation** | `CodeGenerator`, `GenerateProjection` | `sql/catalyst/.../expressions/codegen/GenerateProjection.scala` |
| **Section 4.4.1: Data Sources** | `BaseRelation`, `TableScan` | `sql/core/.../org/apache/spark/sql/sources/interfaces.scala` |
| **Section 4.4.2: User-Defined Types** | `UserDefinedType` | `sql/catalyst/.../org/apache/spark/sql/types/dataTypes.scala` |
| **Section 5.1: JSON Schema Inference** | `JsonRDD.compatibleType` | `sql/core/.../org/apache/spark/sql/json/JsonRDD.scala` |
| **Section 5.2: ML Integration** | `VectorUDT`, `Pipeline` | `mllib/.../org/apache/spark/mllib/linalg/Vectors.scala` |
