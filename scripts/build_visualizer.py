#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Spark SQL 1.3.0 & Catalyst Execution Visualizer Generator
Generates docs/architecture/spark_execution_visualizer.html
"""

import os
import json

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUTPUT_FILE = os.path.join(ROOT_DIR, "docs", "architecture", "spark_execution_visualizer.html")

# Phase Data definition
PHASES_DATA = [
    {
        "id": 0,
        "name": "Thiết Lập & Tổng Quan",
        "shortName": "0. Khởi Tạo",
        "tagline": "Khởi tạo DataFrame từ RDD Case Class và Đăng ký Temporary Table",
        "workload": 'case class Person(name: String, age: Int)\nval rdd = sc.parallelize(Seq(Person("Alice", 25), Person("Bob", 15)))\nval df = sqlContext.createDataFrame(rdd)\ndf.registerTempTable("people")\nval result = sqlContext.sql("SELECT name, age + 1 FROM people WHERE age > 20").collect()',
        "bluf": "DataFrame trong Spark SQL 1.3.0 thực chất là một lớp vỏ bọc trì hoãn (Lazy Wrapper) bọc quanh một cây Kế hoạch Logic (LogicalPlan). Khi người dùng gọi createDataFrame(rdd), Spark không hề chuyển đổi dữ liệu ngay, mà dùng cơ chế Scala Reflection trích xuất lược đồ (StructType), bọc rdd vào node LogicalRDD, và đăng ký ánh xạ tên bảng vào SimpleCatalog.",
        "goal": "Xây dựng bối cảnh thực thi, suy luận schema từ Scala Case Class qua Reflection, và đăng ký bảng 'people' vào Catalog để phục vụ truy vấn quan hệ sau này.",
        "invariants": "• Lược đồ Schema bất biến: StructType(StructField('name', StringType), StructField('age', IntegerType))\n• Dữ liệu rdd chưa hề được thực thi (Lazy Evaluation)\n• Catalog lưu cặp khóa-giá trị: 'people' -> LogicalRDD([name#0, age#1], rowRDD)",
        "complexity": "• Thời gian: O(1) suy luận schema (Reflection cache) + O(1) đăng ký Catalog\n• Bộ nhớ: O(1) metadata trên Driver JVM Heap, 0 byte dữ liệu di chuyển trên mạng",
        "steps": [
            "1. Gọi ScalaReflection.schemaFor[Person] để phân tích TypeTag, trích xuất cấu trúc trường: 'name: String', 'age: Int'.",
            "2. Chuyển đổi Seq[Product] sang rowRDD thông qua RDDConversions.productToRowRdd.",
            "3. Tạo đối tượng LogicalRDD(attributeSeq, rowRDD) đóng vai trò là lá (LeafNode) của kế hoạch logic.",
            "4. DataFrame.registerTempTable('people') chuyển lời gọi sang sqlContext.registerDataFrameAsTable.",
            "5. SimpleCatalog ghi nhận tên 'people' trỏ vào cây con LogicalRDD trong bảng băm cục bộ (HashMap)."
        ],
        "paperCitation": "Section 3.1 & 3.5: 'DataFrames are distributed collections of rows with a schema... Spark SQL uses Scala reflection to automatically infer the schema of case classes.'",
        "academicDefense": {
            "question": "Tại sao Spark SQL lại cần bọc RDD vào LogicalRDD thay vì xử lý trực tiếp trên RDD nguyên bản?",
            "answer": "Bởi vì RDD thô là một 'hộp đen' đối với trình biên dịch (Opaque Closure). Khi RDD được bọc vào LogicalRDD kèm thuộc tính Schema rõ ràng (AttributeReference), Catalyst Optimizer mới có thể 'nhìn thấu' cấu trúc các cột, từ đó thực hiện đẩy bộ lọc xuống nguồn (Filter Pushdown) và cắt tỉa cột thừa (Column Pruning) trên cây AST."
        },
        "fileCoords": {
            "file": "repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/SQLContext.scala",
            "class": "SQLContext",
            "method": "def createDataFrame[A <: Product : TypeTag](rdd: RDD[A]): DataFrame",
            "lines": "314 - 320",
            "snippet": """def createDataFrame[A <: Product : TypeTag](rdd: RDD[A]): DataFrame = {
  SparkPlan.currentContext.set(self)
  val schema = ScalaReflection.schemaFor[A].dataType.asInstanceOf[StructType]
  val attributeSeq = schema.toAttributes
  val rowRDD = RDDConversions.productToRowRdd(rdd, schema)
  DataFrame(self, LogicalRDD(attributeSeq, rowRDD)(self))
}

private[sql] def registerDataFrameAsTable(df: DataFrame, tableName: String): Unit = {
  catalog.registerTable(Seq(tableName), df.logicalPlan)
}"""
        },
        "astNodes": [
            {"id": "n_df", "label": "DataFrame", "sub": "Lazy Wrapper", "type": "wrapper", "x": 300, "y": 50},
            {"id": "n_lrdd", "label": "LogicalRDD", "sub": "[name#0, age#1], rowRDD", "type": "resolved", "x": 300, "y": 150},
            {"id": "n_cat", "label": "SimpleCatalog", "sub": "people -> LogicalRDD", "type": "catalog", "x": 100, "y": 150}
        ],
        "astEdges": [
            {"from": "n_df", "to": "n_lrdd", "label": "bọc logicalPlan"},
            {"from": "n_cat", "to": "n_lrdd", "label": "đăng ký bảng", "dashed": True}
        ]
    },
    {
        "id": 1,
        "name": "Pha 1: Phân Tích Cú Pháp SQL",
        "shortName": "1. SQL Parse",
        "tagline": "Chuyển chuỗi SQL thành Cây Cú pháp Chưa phân giải (Unresolved AST)",
        "workload": 'val df = sqlContext.sql("SELECT name, age + 1 FROM people WHERE age > 20")',
        "bluf": "Chuỗi truy vấn SQL khai báo được bộ phân tích cú pháp SparkSQLParser (dựa trên Scala Parser Combinators) quét từ vựng và dựng thành một cây AST bất biến. Tại thời điểm này, mọi tên thuộc tính ('name, 'age) và quan hệ ('people) đều mang trạng thái Unresolved — hệ thống hoàn toàn chưa biết bảng 'people' có tồn tại hay cột 'age' có kiểu dữ liệu gì.",
        "goal": "Chuyển đổi chuỗi ký tự tự nhiên SQL thành cấu trúc cây đại số quan hệ Unresolved Logical Plan theo đúng ngữ pháp SQL chuẩn.",
        "invariants": "• Cây AST là bất biến (Immutable TreeNode)\n• Mọi biểu thức là UnresolvedAttribute hoặc UnresolvedRelation\n• Gọi .dataType trên bất kỳ node nào ở giai đoạn này sẽ ném ra ngoại lệ UnresolvedException",
        "complexity": "• Thời gian: O(|SQL Text|) phân tích từ vựng và cú pháp dựa trên ngữ pháp BNF\n• Bộ nhớ: O(Nodes) cấp phát các case class TreeNode trên Driver JVM Heap",
        "steps": [
            "1. sqlContext.sql(sqlText) tiếp nhận câu lệnh SQL.",
            "2. Gọi parseSql(sqlText): trước tiên thử với ddlParser, nếu không khớp lệnh DDL thì chuyển sang sqlParser (SparkSQLParser).",
            "3. SparkSQLParser khớp cú pháp SELECT-FROM-WHERE:",
            "   - Mệnh đề FROM: tạo node UnresolvedRelation(Seq('people')).",
            "   - Mệnh đề WHERE: tạo node Filter(GreaterThan(UnresolvedAttribute('age'), Literal(20))).",
            "   - Mệnh đề SELECT: tạo node Project(Seq(UnresolvedAttribute('name'), Alias(Add(UnresolvedAttribute('age'), Literal(1)), '(age + 1)'))).",
            "4. Đóng gói cây Unresolved Logical Plan trả về cho hàm dựng DataFrame."
        ],
        "paperCitation": "Section 4.3.1: 'In the first phase, relation resolution begins with an unresolved logical plan... Spark SQL uses Catalyst to parse SQL queries into abstract syntax trees.'",
        "academicDefense": {
            "question": "Tại sao Spark không kiểm tra luôn kiểu dữ liệu của cột 'age' trong lúc Parser đang chạy để tiết kiệm một pha duyệt cây?",
            "answer": "Đó là nguyên tắc phân rã trách nhiệm (Separation of Concerns) kinh điển của trình biên dịch: Parser chỉ có nhiệm vụ đảm bảo tính đúng đắn về mặt văn phạm (Syntax), còn ngữ nghĩa (Semantics - bảng có tồn tại không, cột kiểu gì) phải phụ thuộc vào Catalog và ngữ cảnh lúc chạy. Ghép hai bước này lại sẽ làm Parser cực kỳ mong manh và không thể hỗ trợ các nguồn ngoài (Data Sources)."
        },
        "fileCoords": {
            "file": "repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/SQLContext.scala",
            "class": "SQLContext & SparkSQLParser",
            "method": "def sql(sqlText: String): DataFrame",
            "lines": "913 - 919 & 133 - 135",
            "snippet": """def sql(sqlText: String): DataFrame = {
  if (conf.dialect == "sql") {
    DataFrame(this, parseSql(sqlText))
  } else {
    sys.error(s"Unsupported SQL dialect: ${conf.dialect}")
  }
}

protected[sql] def parseSql(sql: String): LogicalPlan = {
  ddlParser(sql, false).getOrElse(sqlParser(sql))
}"""
        },
        "astNodes": [
            {"id": "p1_proj", "label": "Project [ 'name, ('age + 1) ]", "sub": "Unresolved NamedExpressions", "type": "unresolved", "x": 300, "y": 50},
            {"id": "p1_filt", "label": "Filter ('age > 20)", "sub": "Unresolved Predicate", "type": "unresolved", "x": 300, "y": 150},
            {"id": "p1_rel", "label": "UnresolvedRelation", "sub": "table: 'people'", "type": "unresolved", "x": 300, "y": 250}
        ],
        "astEdges": [
            {"from": "p1_proj", "to": "p1_filt", "label": "child"},
            {"from": "p1_filt", "to": "p1_rel", "label": "child"}
        ]
    },
    {
        "id": 2,
        "name": "Pha 2: Phân Giải Ngữ Nghĩa Eager (Analysis)",
        "shortName": "2. Analysis",
        "tagline": "Tra cứu Catalog, gán ExprId, và Xác thực Lược đồ Eager (Fail-Fast)",
        "workload": 'DataFrame(sqlContext, parseSql(...)) -> qe.assertAnalyzed()',
        "bluf": "Khác với quan niệm sai lầm phổ biến rằng Spark SQL hoàn toàn lười biếng (lazy), pha Analysis trong Spark 1.3.0 được kích hoạt NGAY LẬP TỨC (Eager Analysis) khi đối tượng DataFrame được khởi tạo thông qua qe.assertAnalyzed(). Catalyst dùng SimpleCatalog để thay thế UnresolvedRelation bằng LogicalRDD, gán định danh duy nhất (ExprId) cho từng thuộc tính, và kiểm tra tính tương thích của kiểu dữ liệu.",
        "goal": "Biến đổi cây Unresolved AST thành Resolved Logical Plan; phát hiện sớm các lỗi sai tên cột/bảng (Fail-Fast) trước khi phân phối công việc xuống cluster.",
        "invariants": "• Mọi thuộc tính đều được gán ExprId duy nhất (ví dụ: name#0, age#1, alias#2)\n• Mọi biểu thức đều có kiểu dữ liệu xác định (age#1: IntegerType, 20: IntegerType)\n• Không còn bất kỳ node UnresolvedRelation hoặc UnresolvedAttribute nào trên cây",
        "complexity": "• Thời gian: O(Rules × Nodes) duyệt cây qua RuleExecutor (FixedPoint)\n• Bộ nhớ: O(Nodes) tạo cây Resolved Logical Plan mới trong JVM Heap",
        "steps": [
            "1. Hàm dựng DataFrame gọi qe.assertAnalyzed(), ép thuộc tính lười 'analyzed' phải được tính toán ngay.",
            "2. Rule ResolveRelations tra cứu 'people' trong SimpleCatalog, tìm thấy LogicalRDD([name#0, age#1]) và thay thế node UnresolvedRelation.",
            "3. Rule EliminateSubQueries bóc tách lớp vỏ bọc Subquery không cần thiết.",
            "4. Rule ResolveReferences duyệt các biểu thức trong Filter và Project, so khớp tên chuỗi 'name' và 'age' với danh sách thuộc tính con, biến đổi thành AttributeReference(name, StringType, exprId=0) và AttributeReference(age, IntegerType, exprId=1).",
            "5. typeCoercionRules & CheckAnalysis xác thực: GreaterThan(age#1, Literal(20)) có hai vế cùng là IntegerType (hợp lệ); Add(age#1, Literal(1)) có kết quả IntegerType."
        ],
        "paperCitation": "Section 4.3.1: 'Relation resolution uses a Catalog object to track data sources... attributes are assigned a unique ID... Type coercion rules automatically insert Cast expressions where needed.'",
        "academicDefense": {
            "question": "Tại sao Spark 1.3.0 lại áp dụng Eager Analysis cho DataFrame thay vì đợi đến lúc gọi action như collect()?",
            "answer": "Để đảm bảo triết lý Fail-Fast! Người dùng viết một pipeline ETL dài hàng trăm dòng lệnh DataFrame không muốn chờ 2 tiếng chạy job phân tán rồi mới nhận lỗi gõ sai chính tả tên cột ở dòng đầu tiên. Eager Analysis bắt ngay lỗi cú pháp/lược đồ tại client trong vài mili-giây."
        },
        "fileCoords": {
            "file": "repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/DataFrame.scala",
            "class": "DataFrame & SQLContext#QueryExecution",
            "method": "def this(sqlContext: SQLContext, logicalPlan: LogicalPlan)",
            "lines": "130 - 138 & 1068 - 1075",
            "snippet": """def this(sqlContext: SQLContext, logicalPlan: LogicalPlan) = {
  this(sqlContext, {
    val qe = sqlContext.executePlan(logicalPlan)
    if (sqlContext.conf.dataFrameEagerAnalysis) {
      qe.assertAnalyzed()  // Ép phân tích cú pháp ngữ nghĩa ngay lập tức!
    }
    qe
  })
}

// Bên trong QueryExecution (SQLContext.scala):
def assertAnalyzed(): Unit = checkAnalysis(analyzed)
lazy val analyzed: LogicalPlan = analyzer(logical)"""
        },
        "astNodes": [
            {"id": "p2_proj", "label": "Project [name#0, (age#1 + 1) AS (age + 1)#2]", "sub": "Resolved Expressions", "type": "resolved", "x": 300, "y": 50},
            {"id": "p2_filt", "label": "Filter (age#1 > 20)", "sub": "age#1: IntegerType > 20", "type": "resolved", "x": 300, "y": 150},
            {"id": "p2_rel", "label": "LogicalRDD [name#0, age#1]", "sub": "from Case Class Person RDD", "type": "resolved", "x": 300, "y": 250}
        ],
        "astEdges": [
            {"from": "p2_proj", "to": "p2_filt", "label": "child"},
            {"from": "p2_filt", "to": "p2_rel", "label": "child"}
        ]
    },
    {
        "id": 3,
        "name": "Pha 3: Tối Ưu Hóa Logic Trì Hoãn (Optimization)",
        "shortName": "3. Optimization",
        "tagline": "Áp dụng các luật RBO chuẩn mực đến Điểm Bất Động (Fixed-Point Convergence)",
        "workload": 'lazy val optimizedPlan: LogicalPlan = optimizer(withCachedData)',
        "bluf": "Pha tối ưu logic là hoàn toàn TRÌ HOÃN (Lazy), chỉ chạy khi có một Action kích hoạt kế hoạch thực thi. Catalyst Optimizer áp dụng tập luật biến đổi đại số quan hệ (RBO) gom thành các Batch, lặp lại cho đến khi đạt điểm hội tụ bất động (FixedPoint(100)). Với truy vấn của chúng ta, vị từ age > 20 đã nằm sẵn bên dưới phép chiếu Project, và ColumnPruning xác nhận cả hai cột name và age đều cần thiết.",
        "goal": "Viết lại cây AST sang dạng thức tương đương có chi phí tính toán và chuyển dữ liệu thấp nhất thông qua các luật đại số chuẩn mực.",
        "invariants": "• Tính bảo toàn ngữ nghĩa: ∀ row, Output(OptimizedPlan) == Output(AnalyzedPlan)\n• Fixed-Point Stopping Criteria: curPlan.fastEquals(lastPlan) == true\n• Không dư thừa phép chiếu hoặc biểu thức hằng số",
        "complexity": "• Thời gian: O(Iterations × Rules × Nodes), dừng ngay sau vòng lặp đầu tiên nếu cây không đổi\n• Bộ nhớ: O(Nodes) tái sử dụng node cũ qua fastEquals, triệt tiêu cấp phát GC Churn",
        "steps": [
            "1. Truy vấn gọi action kích hoạt qe.optimizedPlan = optimizer(withCachedData).",
            "2. Batch 'Filter Pushdown' chạy các luật: CombineFilters, PushPredicateThroughProject, PushPredicateThroughJoin, ColumnPruning.",
            "3. Kiểm tra PushPredicateThroughProject: vị từ Filter(age#1 > 20) đã nằm bên dưới Project nên thỏa mãn tối ưu.",
            "4. Kiểm tra ColumnPruning: Project yêu cầu name#0 và age#1; Filter yêu cầu age#1. Toàn bộ 2 cột của LogicalRDD đều được giữ lại.",
            "5. Batch 'ConstantFolding' kiểm tra: Add(age#1, Literal(1)) không thể gấp hằng số vì chứa biến cột. Literal(20) đã tối giản.",
            "6. RuleExecutor so sánh curPlan.fastEquals(lastPlan) -> đạt điểm dừng Fixed-Point sau 1 iteration."
        ],
        "paperCitation": "Section 4.3.2: 'The logical optimization phase applies standard rule-based optimizations... including predicate pushdown, projection pruning, constant folding, and boolean simplification.'",
        "academicDefense": {
            "question": "Nếu câu truy vấn là 'SELECT name FROM (SELECT name, age FROM people) WHERE age > 20', điều gì sẽ xảy ra trong pha này?",
            "answer": "Khi đó cây ban đầu sẽ có Filter nằm TRÊN Project trung gian. Luật PushPredicateThroughProject trong Batch Filter Pushdown sẽ hoán đổi vị trí: đẩy Filter xuống trước Project, giúp dữ liệu được lọc trước khi thực hiện phép chiếu, giảm thiểu khối lượng bản ghi đi vào các toán tử phía trên."
        },
        "fileCoords": {
            "file": "repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala",
            "class": "Optimizer & RuleExecutor",
            "method": "def execute(plan: TreeType): TreeType",
            "lines": "34 - 56 & 46 - 75",
            "snippet": """// sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/rules/RuleExecutor.scala:
while (continue) {
  curPlan = batch.rules.foldLeft(curPlan) { (plan, rule) => rule(plan) }
  iteration += 1
  if (iteration > batch.strategy.maxIterations) continue = false
  if (curPlan.fastEquals(lastPlan)) {
    logTrace(s"Fixed point reached for batch ${batch.name} after ${iteration - 1} iterations.")
    continue = false
  }
  lastPlan = curPlan
}"""
        },
        "astNodes": [
            {"id": "p3_proj", "label": "Project [name#0, (age#1 + 1) AS (age + 1)#2]", "sub": "Optimized Projection", "type": "optimized", "x": 300, "y": 50},
            {"id": "p3_filt", "label": "Filter (age#1 > 20)", "sub": "Pushed-down Predicate", "type": "optimized", "x": 300, "y": 150},
            {"id": "p3_rel", "label": "LogicalRDD [name#0, age#1]", "sub": "Pruned Scan Source", "type": "optimized", "x": 300, "y": 250}
        ],
        "astEdges": [
            {"from": "p3_proj", "to": "p3_filt", "label": "child"},
            {"from": "p3_filt", "to": "p3_rel", "label": "child"}
        ]
    },
    {
        "id": 4,
        "name": "Pha 4: Lập Kế Hoạch Vật Lý & Phân Vùng",
        "shortName": "4. Physical Plan",
        "tagline": "Ánh xạ sang SparkPlan phân tán và Kiểm tra Shuffle Exchange",
        "workload": 'lazy val sparkPlan = planner(optimizedPlan).next()\nlazy val executedPlan = prepareForExecution(sparkPlan)',
        "bluf": "Trong pha này, Kế hoạch Logic trừu tượng được bộ lập lịch SparkPlanner chuyển dịch thành Kế hoạch Vật lý cụ thể (SparkPlan). Chiến lược BasicOperators ánh xạ logical.Project sang execution.Project, Filter sang execution.Filter, và LogicalRDD sang execution.PhysicalRDD. Sau đó, prepareForExecution chạy quy tắc AddExchange: do cả hai toán tử đều là các phép biến đổi cục bộ 1-1 (UnaryNode), Spark không chèn thêm bất kỳ toán tử Shuffle nào, giữ toàn bộ pipeline chạy liên tục trong 1 Stage duy nhất.",
        "goal": "Xác định thuật toán thực thi vật lý cụ thể trên cluster và thiết lập ranh giới truyền thông mạng (Shuffle / Partitioning).",
        "invariants": "• Mọi toán tử vật lý đều kế thừa từ SparkPlan\n• requiredChildDistribution của Project và Filter đều là UnspecifiedDistribution\n• Zero Shuffle Exchange: không có phân vùng lại dữ liệu qua mạng",
        "complexity": "• Thời gian: O(Strategies × PatternMatching)\n• Bộ nhớ: O(Physical Nodes) trên JVM Heap",
        "steps": [
            "1. qe.sparkPlan gọi planner(optimizedPlan).next().",
            "2. SparkPlanner thử lần lượt các Strategies: DataSourceStrategy, HashAggregation, LeftSemiJoin, HashJoin, InMemoryScans, BasicOperators.",
            "3. BasicOperators bắt trúng các pattern:\n   - logical.Project -> execution.Project(projectList, planLater(child))\n   - logical.Filter -> execution.Filter(condition, planLater(child))\n   - logical.LogicalRDD -> execution.PhysicalRDD(output, rdd)",
            "4. prepareForExecution kích hoạt batch 'Add exchange' với quy tắc AddExchange(self).",
            "5. AddExchange kiểm tra requiredChildDistribution của từng node con so với outputPartitioning của node cha.",
            "6. Vì cả hai toán tử là UnaryNode trên cùng phân vùng, không cần trao đổi dữ liệu qua mạng -> Cây ExecutedPlan được hoàn tất mà không có Exchange node!"
        ],
        "paperCitation": "Section 4.3.3: 'In the physical planning phase, Spark SQL takes a logical plan and generates one or more physical plans, using physical operators that match the Spark execution engine... It then selects a plan using a cost model.'",
        "academicDefense": {
            "question": "Khi nào thì SparkPlanner sẽ tự động chèn thêm node ShuffledExchange vào cây kế hoạch vật lý?",
            "answer": "Khi toán tử cha yêu cầu một phân bố dữ liệu cụ thể (ClusteredDistribution) mà toán tử con không đáp ứng được — ví dụ như khi thực hiện GROUP BY, DISTINCT, hoặc ShuffleHashJoin. Khi đó AddExchange sẽ tự động chèn ShuffleExchangeExec để gom các bản ghi có cùng khóa băm về cùng một Worker."
        },
        "fileCoords": {
            "file": "repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/SQLContext.scala",
            "class": "SparkPlanner & prepareForExecution",
            "method": "lazy val sparkPlan & lazy val executedPlan",
            "lines": "1050 - 1053 & 1079 - 1086",
            "snippet": """protected[sql] val prepareForExecution = new RuleExecutor[SparkPlan] {
  val batches =
    Batch("Add exchange", Once, AddExchange(self)) :: Nil
}

lazy val sparkPlan: SparkPlan = {
  SparkPlan.currentContext.set(self)
  planner(optimizedPlan).next()
}
lazy val executedPlan: SparkPlan = prepareForExecution(sparkPlan)"""
        },
        "astNodes": [
            {"id": "p4_proj", "label": "execution.Project", "sub": "output: name#0, (age + 1)#2", "type": "physical", "x": 300, "y": 50},
            {"id": "p4_filt", "label": "execution.Filter", "sub": "condition: age#1 > 20", "type": "physical", "x": 300, "y": 150},
            {"id": "p4_rdd", "label": "execution.PhysicalRDD", "sub": "Partition-local Streaming", "type": "physical", "x": 300, "y": 250}
        ],
        "astEdges": [
            {"from": "p4_proj", "to": "p4_filt", "label": "child"},
            {"from": "p4_filt", "to": "p4_rdd", "label": "child"}
        ]
    },
    {
        "id": 5,
        "name": "Pha 5: Sinh Mã Thực Thi & Đột Biến Bộ Nhớ Reusable Row",
        "shortName": "5. Codegen & Memory",
        "tagline": "Khởi tạo GenericMutableRow duy nhất và Biên dịch Bytecode bằng Scala Quasiquotes",
        "workload": 'val resuableProjection = buildProjection()\niter.map(resuableProjection) // Reusable Row Pattern!',
        "bluf": "Đây là bí mật hiệu năng cốt tử của Spark SQL 1.3.0: Thay vì cấp phát một đối tượng Java GenericRow mới cho mỗi bản ghi đi qua phép chiếu (Project) — gây ra hàng triệu đối tượng rác khiến bộ thu gom rác Java GC bị quá tải (Stop-the-World GC Pause) — Spark sử dụng mẫu thiết kế Reusable Row Pattern. Hàm buildProjection() được gọi MỘT LẦN DUY NHẤT cho mỗi phân vùng (mapPartitions), khởi tạo một thực thể GenericMutableRow(2). Với mỗi bản ghi, mã bytecode sinh ra qua Quasiquotes sẽ ghi đè trực tiếp (in-place mutation) giá trị mới vào mảng bộ nhớ của hàng này!",
        "goal": "Sinh mã bytecode Quasiquotes tối ưu hóa CPU và tái sử dụng bộ nhớ RAM tuyệt đối thông qua GenericMutableRow để triệt tiêu chi phí GC Churn.",
        "invariants": "• Chỉ có 1 đối tượng GenericMutableRow được cấp phát trên mỗi Task Partition\n• Giá trị được ghi đè trực tiếp vào mutableRow.values(0) và values(1)\n• Rủi ro bất biến: Không bao giờ được lưu tham chiếu mutableRow vào danh sách đệm mà không gọi .copy()",
        "complexity": "• Thời gian: O(1) ToolBox compilation + O(1) CPU register access cho mỗi bản ghi\n• Bộ nhớ: O(1) Heap allocation cho toàn bộ phân vùng (1 đối tượng duy nhất)",
        "steps": [
            "1. execution.Project chuẩn bị thực thi: lazy val buildProjection = newMutableProjection(projectList, child.output).",
            "2. GenerateMutableProjection dùng Scala Quasiquotes sinh mã Scala AST: khai báo 'private[this] var mutableRow = new GenericMutableRow(2)'.",
            "3. Scala ToolBox biên dịch mã này ra Java Bytecode và trả về hàm khởi tạo MutableProjection.",
            "4. Trong Project.execute(): child.execute().mapPartitions { iter => val resuableProjection = buildProjection(); iter.map(resuableProjection) }.",
            "5. execution.Filter chuẩn bị: GeneratePredicate sinh mã bytecode kiểm tra điều kiện (i.getInt(1) > 20) trực tiếp trên kiểu nguyên thủy, tránh boxing/unboxing.",
            "6. Thực thể GenericMutableRow nằm cố định trong RAM Executor tại địa chỉ ô nhớ 0x7F9A2B10, sẵn sàng cho luồng dữ liệu đi qua."
        ],
        "paperCitation": "Section 4.3.4: 'Spark SQL uses Scala quasiquotes to compile expression trees to JVM bytecode at runtime... eliminating virtual function dispatch and boxing overhead.'",
        "academicDefense": {
            "question": "Tại sao mã nguồn của Spark lại khai báo 'val resuableProjection = buildProjection()' bên trong mapPartitions mà không viết ngắn gọn là rdd.map(buildProjection())?",
            "answer": "Nếu viết bên trong hàm map thông thường, đối tượng MutableProjection và GenericMutableRow sẽ bị khởi tạo lặp đi lặp lại cho TỪNG DÒNG dữ liệu! Đặt nó vào bên trong mapPartitions đảm bảo chỉ DUY NHẤT 1 ĐỐI TƯỢNG được tạo ra trên toàn bộ phân vùng hàng triệu dòng, triệt tiêu 100% chi phí cấp phát Heap của JVM."
        },
        "fileCoords": {
            "file": "repos/spark-1.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/codegen/GenerateMutableProjection.scala",
            "class": "GenerateMutableProjection & basicOperators.scala",
            "method": "def create(expressions: Seq[Expression]): (() => MutableProjection)",
            "lines": "51 - 71 & 35 - 44",
            "snippet": """// sql/catalyst/.../codegen/GenerateMutableProjection.scala:
val code = q\"\"\"
  () => { new $mutableProjectionType {
    private[this] var $mutableRowName: $mutableRowType =
      new $genericMutableRowType(${expressions.size})

    def apply(i: $rowType): $rowType = {
      ..$projectionCode
      mutableRow  // Trả về chính đối tượng duy nhất này!
    }
  } }
\"\"\"

// sql/core/.../execution/basicOperators.scala:
case class Project(projectList: Seq[NamedExpression], child: SparkPlan) extends UnaryNode {
  @transient lazy val buildProjection = newMutableProjection(projectList, child.output)

  override def execute() = child.execute().mapPartitions { iter =>
    val resuableProjection = buildProjection()
    iter.map(resuableProjection)
  }
}"""
        },
        "astNodes": [
            {"id": "p5_proj", "label": "Project (Codegen MutableProjection)", "sub": "buildProjection() in mapPartitions", "type": "codegen", "x": 300, "y": 50},
            {"id": "p5_filt", "label": "Filter (Codegen Predicate)", "sub": "conditionEvaluator: Row => Boolean", "type": "codegen", "x": 300, "y": 150},
            {"id": "p5_row", "label": "GenericMutableRow(2)", "sub": "RAM Address: 0x7F9A2B10 (Single Instance)", "type": "memory", "x": 300, "y": 250}
        ],
        "astEdges": [
            {"from": "p5_proj", "to": "p5_filt", "label": "pulls from"},
            {"from": "p5_proj", "to": "p5_row", "label": "mutates in-place", "dashed": True}
        ]
    },
    {
        "id": 6,
        "name": "Pha 6: Thực Thi Kéo Phân Tán & Đóng Gói Kết Quả",
        "shortName": "6. Execution & Collect",
        "tagline": "Volcano Pull Iterator Pipeline: Alice được chọn, Bob bị loại bỏ, và convertRowToScala an toàn",
        "workload": 'val result = sqlContext.sql(...).collect()',
        "bluf": "Khi Driver gọi .collect(), Spark Core lập lịch gửi ResultTask tới Executor để thực thi chuỗi Iterator dạng kéo (Volcano Iterator Pull Pipeline). Bản ghi Alice (25) vượt qua bộ lọc age > 20, kích hoạt Project ghi đè 'Alice' và 26 vào GenericMutableRow, sau đó được convertRowToScala sao chép an toàn vào mảng kết quả. Ngược lại, bản ghi Bob (15) bị bộ lọc Filter LOẠI BỎ NGAY LẬP TỨC: hàm Project không hề được gọi, GenericMutableRow không bị đụng tới, bảo vệ toàn bộ tài nguyên CPU và bộ nhớ!",
        "goal": "Vận hành đường ống kéo dữ liệu (Pipelined Iterator), loại bỏ bản ghi không thỏa mãn, và chuyển đổi mảng kết quả an toàn về Driver JVM Heap.",
        "invariants": "• Pull Stream Invariant: Chỉ kéo bản ghi tiếp theo khi toán tử cha gọi .next()\n• Filter Drop Invariant: Bob bị dừng tại Filter, không kích hoạt Project.apply()\n• Materialization Invariant: convertRowToScala tạo bản sao GenericRowWithSchema độc lập",
        "complexity": "• Thời gian: O(Passed Tuples × Expressions) + O(Dropped Tuples × Filter Predicate)\n• Bộ nhớ: O(Passed Tuples) sao chép an toàn trả về Driver, 0 byte cho bản ghi bị loại bỏ",
        "steps": [
            "1. Driver gọi collect() -> executedPlan.executeCollect() gửi ResultTask xuống Executor.",
            "2. Top iterator bắt đầu kéo dữ liệu theo cơ chế Volcano Pull: map(convertRowToScala) kéo từ Project.execute().",
            "3. Project.execute() kéo từ Filter.execute(), Filter kéo từ PhysicalRDD.",
            "4. Bản ghi 1 - Alice (25):\n   - PhysicalRDD nhả GenericRow('Alice', 25).\n   - Filter chạy predicate (25 > 20) -> TRUE! Alice đi tiếp.\n   - Project chạy resuableProjection: ghi 'Alice' vào values(0), ghi 25 + 1 = 26 vào values(1) của GenericMutableRow.\n   - convertRowToScala sao chép thành GenericRowWithSchema(Array('Alice', 26)) và đưa vào mảng kết quả.",
            "5. Bản ghi 2 - Bob (15):\n   - PhysicalRDD nhả GenericRow('Bob', 15).\n   - Filter chạy predicate (15 > 20) -> FALSE! Bob bị LOẠI BỎ ngay lập tức!\n   - Vòng lặp Filter tiếp tục, KHÔNG HỀ GỌI Project.resuableProjection!\n   - GenericMutableRow giữ nguyên, không tiêu tốn thêm bất kỳ byte RAM nào.",
            "6. Executor hoàn tất partition, gửi mảng Array(Row('Alice', 26)) về Driver thông qua Spark BlockManager/Netty."
        ],
        "paperCitation": "Section 4.3.4 & 4.3.3: 'Physical operators process rows using a pull-based iterator interface... executeCollect() returns an array of standard Scala objects by copying them out of internal mutable rows.'",
        "academicDefense": {
            "question": "Tại sao trong SparkPlan.scala, hàm executeCollect lại cần gọi 'ScalaReflection.convertRowToScala(_, schema)' mà không trả thẳng mảng các đối tượng Row nội bộ?",
            "answer": "Đây là ranh giới sống còn của Reusable Row Pattern! Đối tượng nội bộ là GenericMutableRow dùng chung. Nếu trả thẳng mảng tham chiếu này về Driver, tất cả các phần tử trong mảng sẽ cùng trỏ vào một ô nhớ duy nhất và đều mang giá trị của bản ghi CUỐI CÙNG! convertRowToScala có nhiệm vụ 'đóng băng' (freeze/clone) dữ liệu thành GenericRowWithSchema bất biến an toàn trước khi trả cho người dùng."
        },
        "fileCoords": {
            "file": "repos/spark-1.3.0/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala",
            "class": "SparkPlan & ScalaReflection",
            "method": "def executeCollect(): Array[Row]",
            "lines": "82 - 84 & 92 - 97",
            "snippet": """// sql/core/.../execution/SparkPlan.scala:
def executeCollect(): Array[Row] = {
  execute().map(ScalaReflection.convertRowToScala(_, schema)).collect()
}

// sql/catalyst/.../catalyst/ScalaReflection.scala:
def convertRowToScala(r: Row, schema: StructType): Row = {
  // Đóng băng đối tượng mutableRow thành bản sao độc lập kèm schema!
  new GenericRowWithSchema(
    r.toSeq.zip(schema.fields.map(_.dataType))
      .map(r_dt => convertToScala(r_dt._1, r_dt._2)).toArray, schema)
}"""
        },
        "astNodes": [
            {"id": "p6_res", "label": "Driver Result Array", "sub": "Array(Row('Alice', 26))", "type": "result", "x": 300, "y": 30},
            {"id": "p6_proj", "label": "Project.execute()", "sub": "Alice: ('Alice', 26) [Bob skipped]", "type": "codegen", "x": 300, "y": 110},
            {"id": "p6_filt", "label": "Filter.execute()", "sub": "Alice: Pass | Bob: DROPPED", "type": "physical", "x": 300, "y": 190},
            {"id": "p6_rdd", "label": "PhysicalRDD (Iter)", "sub": "Emits: Alice(25), Bob(15)", "type": "physical", "x": 300, "y": 270}
        ],
        "astEdges": [
            {"from": "p6_res", "to": "p6_proj", "label": "collect pulls"},
            {"from": "p6_proj", "to": "p6_filt", "label": "pulls passed"},
            {"from": "p6_filt", "to": "p6_rdd", "label": "pulls raw"}
        ]
    }
]

print(f"Total phases defined: {len(PHASES_DATA)}")

# Generate HTML file
os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)

# Read HTML template template string
html_content = f"""<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Spark SQL 1.3.0 & Catalyst Execution Visualizer</title>
  <style>
    :root {{
      --bg-base: #0a0f1d;
      --bg-surface: #111827;
      --bg-card: #1e293b;
      --bg-card-hover: #334155;
      --border: #334155;
      --border-light: #475569;
      --border-accent: #38bdf8;
      --text-main: #f8fafc;
      --text-muted: #94a3b8;
      --accent-blue: #38bdf8;
      --accent-emerald: #10b981;
      --accent-amber: #f59e0b;
      --accent-purple: #a855f7;
      --accent-rose: #f43f5e;
      --font-sans: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif;
      --font-mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace;
    }}
    * {{ box-sizing: border-box; margin: 0; padding: 0; }}
    body {{
      background-color: var(--bg-base);
      color: var(--text-main);
      font-family: var(--font-sans);
      line-height: 1.5;
      min-height: 100vh;
      display: flex;
      flex-direction: column;
    }}
    ::-webkit-scrollbar {{ width: 8px; height: 8px; }}
    ::-webkit-scrollbar-track {{ background: var(--bg-surface); }}
    ::-webkit-scrollbar-thumb {{ background: var(--border); border-radius: 4px; }}
    header.app-header {{
      background: rgba(17, 24, 39, 0.95);
      backdrop-filter: blur(12px);
      border-bottom: 1px solid var(--border);
      position: sticky; top: 0; z-index: 100;
      padding: 12px 24px;
    }}
    .header-top {{
      display: flex; justify-content: space-between; align-items: center;
      margin-bottom: 10px; flex-wrap: wrap; gap: 12px;
    }}
    .brand-title {{ display: flex; align-items: center; gap: 12px; }}
    .brand-logo {{
      width: 38px; height: 38px;
      background: linear-gradient(135deg, #e11d48, #f97316);
      border-radius: 8px; display: flex; align-items: center; justify-content: center;
      color: white; font-weight: 900; font-size: 20px;
      box-shadow: 0 4px 12px rgba(249, 115, 22, 0.35);
    }}
    .brand-text h1 {{ font-size: 1.15rem; font-weight: 700; color: #fff; display: flex; align-items: center; gap: 8px; }}
    .brand-text p {{ font-size: 0.78rem; color: var(--text-muted); }}
    .badge {{
      font-size: 0.72rem; padding: 3px 8px; border-radius: 9999px; font-weight: 600;
      border: 1px solid transparent; display: inline-flex; align-items: center; gap: 4px;
    }}
    .badge-blue {{ background: rgba(56, 189, 248, 0.12); color: #38bdf8; border-color: rgba(56, 189, 248, 0.3); }}
    .badge-amber {{ background: rgba(245, 158, 11, 0.12); color: #fbbf24; border-color: rgba(245, 158, 11, 0.3); }}
    .badge-emerald {{ background: rgba(16, 185, 129, 0.12); color: #34d399; border-color: rgba(16, 185, 129, 0.3); }}
    .badge-purple {{ background: rgba(168, 85, 247, 0.12); color: #c084fc; border-color: rgba(168, 85, 247, 0.3); }}
    .workload-bar {{
      background: rgba(30, 41, 59, 0.7); border: 1px solid var(--border);
      border-radius: 8px; padding: 8px 14px; display: flex; align-items: center;
      justify-content: space-between; gap: 12px; font-family: var(--font-mono);
      font-size: 0.8rem; color: #cbd5e1; overflow-x: auto;
    }}
    .workload-code .keyword {{ color: #f43f5e; font-weight: 600; }}
    .workload-code .str {{ color: #34d399; }}
    .playback-toolbar {{
      display: flex; align-items: center; justify-content: space-between;
      gap: 16px; margin-top: 10px; flex-wrap: wrap;
    }}
    .player-buttons {{ display: flex; align-items: center; gap: 6px; }}
    .btn {{
      background: var(--bg-card); color: var(--text-main);
      border: 1px solid var(--border); border-radius: 6px;
      padding: 6px 12px; font-size: 0.82rem; font-weight: 600;
      cursor: pointer; display: inline-flex; align-items: center; gap: 6px;
      transition: all 0.15s ease; user-select: none;
    }}
    .btn:hover {{ background: var(--bg-card-hover); border-color: var(--border-light); color: #fff; }}
    .btn-primary {{
      background: linear-gradient(135deg, #0284c7, #2563eb);
      border-color: #38bdf8; color: white;
    }}
    .btn-accent {{
      background: rgba(16, 185, 129, 0.15); border-color: rgba(16, 185, 129, 0.4); color: #34d399;
    }}
    .stepper-nav {{
      display: flex; align-items: center; gap: 4px; flex: 1; max-width: 780px;
      background: var(--bg-surface); padding: 4px; border-radius: 8px; border: 1px solid var(--border);
    }}
    .step-pill {{
      flex: 1; text-align: center; padding: 6px 8px; border-radius: 6px;
      font-size: 0.74rem; font-weight: 600; color: var(--text-muted); cursor: pointer;
      transition: all 0.2s ease; white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
    }}
    .step-pill:hover {{ background: rgba(255, 255, 255, 0.05); color: var(--text-main); }}
    .step-pill.active {{
      background: var(--accent-blue); color: #04101e; font-weight: 700;
      box-shadow: 0 2px 10px rgba(56, 189, 248, 0.4);
    }}
    .step-pill.completed {{ color: #38bdf8; }}
    .step-pill.completed::after {{ content: " ✓"; opacity: 0.7; }}
    .speed-select {{
      background: var(--bg-card); color: var(--text-main); border: 1px solid var(--border);
      border-radius: 6px; padding: 5px 8px; font-size: 0.78rem; outline: none; cursor: pointer;
    }}
    main.app-main {{
      flex: 1; display: grid; grid-template-columns: 340px 1fr 420px;
      gap: 16px; padding: 16px 24px; height: calc(100vh - 195px); min-height: 580px;
    }}
    @media (max-width: 1360px) {{ main.app-main {{ grid-template-columns: 320px 1fr 380px; }} }}
    @media (max-width: 1120px) {{ main.app-main {{ grid-template-columns: 1fr; height: auto; }} }}
    .panel {{
      background: var(--bg-surface); border: 1px solid var(--border);
      border-radius: 10px; display: flex; flex-direction: column; overflow: hidden;
      box-shadow: 0 4px 20px rgba(0, 0, 0, 0.25);
    }}
    .panel-header {{
      padding: 12px 16px; background: rgba(30, 41, 59, 0.6);
      border-bottom: 1px solid var(--border); display: flex; align-items: center;
      justify-content: space-between; gap: 8px;
    }}
    .panel-title {{ font-size: 0.88rem; font-weight: 700; color: #fff; display: flex; align-items: center; gap: 8px; }}
    .panel-body {{ flex: 1; overflow-y: auto; padding: 16px; }}
    .section-card {{
      background: var(--bg-card); border: 1px solid var(--border);
      border-radius: 8px; padding: 12px 14px; margin-bottom: 14px;
    }}
    .section-card-title {{
      font-size: 0.78rem; font-weight: 700; text-transform: uppercase;
      letter-spacing: 0.05em; color: var(--accent-blue); margin-bottom: 8px;
      display: flex; align-items: center; gap: 6px;
    }}
    .bluf-text {{ font-size: 0.86rem; color: #e2e8f0; line-height: 1.55; }}
    .list-steps {{ list-style: none; display: flex; flex-direction: column; gap: 8px; }}
    .list-steps li {{
      font-size: 0.8rem; color: #cbd5e1; padding-left: 12px;
      border-left: 2px solid var(--accent-blue); line-height: 1.45;
    }}
    .citation-box {{
      background: rgba(56, 189, 248, 0.06); border: 1px dashed rgba(56, 189, 248, 0.3);
      border-radius: 6px; padding: 10px 12px; font-size: 0.78rem; color: #7dd3fc; font-style: italic;
    }}
    .qa-box {{
      background: rgba(245, 158, 11, 0.07); border: 1px solid rgba(245, 158, 11, 0.25);
      border-radius: 6px; padding: 10px 12px; margin-top: 8px;
    }}
    .qa-question {{ font-size: 0.8rem; font-weight: 700; color: #fbbf24; margin-bottom: 6px; }}
    .qa-answer {{ font-size: 0.8rem; color: #e2e8f0; line-height: 1.45; }}
    .stage-tabs {{
      display: flex; gap: 4px; background: rgba(15, 23, 42, 0.6);
      padding: 3px; border-radius: 6px; border: 1px solid var(--border);
    }}
    .stage-tab-btn {{
      background: transparent; border: none; color: var(--text-muted);
      padding: 5px 12px; border-radius: 4px; font-size: 0.78rem; font-weight: 600;
      cursor: pointer; display: inline-flex; align-items: center; gap: 6px;
    }}
    .stage-tab-btn.active {{ background: var(--bg-card); color: #fff; }}
    .stage-container {{
      position: relative; flex: 1; width: 100%; height: 100%; min-height: 440px;
      background: #070b14; border-radius: 8px; overflow: hidden; display: flex; flex-direction: column;
    }}
    .svg-canvas {{ width: 100%; height: 100%; flex: 1; }}
    .memory-view {{ padding: 20px; overflow-y: auto; height: 100%; display: flex; flex-direction: column; gap: 20px; }}
    .heap-grid {{ display: grid; grid-template-columns: 1fr 1.3fr; gap: 16px; }}
    @media (max-width: 900px) {{ .heap-grid {{ grid-template-columns: 1fr; }} }}
    .heap-card {{ background: var(--bg-card); border: 1px solid var(--border); border-radius: 8px; padding: 14px; }}
    .heap-card-title {{
      font-size: 0.8rem; font-weight: 700; color: var(--accent-emerald);
      margin-bottom: 10px; display: flex; align-items: center; justify-content: space-between;
    }}
    .ram-block {{ background: #0f172a; border: 1px solid #334155; border-radius: 6px; padding: 12px; font-family: var(--font-mono); font-size: 0.78rem; }}
    .ram-header {{ display: flex; justify-content: space-between; color: #64748b; margin-bottom: 8px; border-bottom: 1px dashed #334155; padding-bottom: 4px; }}
    .ram-slot {{
      display: flex; align-items: center; justify-content: space-between; padding: 6px 8px;
      border-radius: 4px; background: rgba(30, 41, 59, 0.4); margin-bottom: 6px;
      border-left: 3px solid var(--accent-blue); transition: all 0.3s ease;
    }}
    .ram-slot.mutated {{
      background: rgba(16, 185, 129, 0.2); border-left-color: var(--accent-emerald);
      animation: pulseHighlight 0.6s ease;
    }}
    @keyframes pulseHighlight {{
      0% {{ transform: scale(0.98); background: rgba(16, 185, 129, 0.4); }}
      100% {{ transform: scale(1); background: rgba(16, 185, 129, 0.2); }}
    }}
    .ram-slot-label {{ color: #94a3b8; }}
    .ram-slot-value {{ font-weight: 700; color: #fff; }}
    .debugger-view {{ padding: 16px; overflow-y: auto; height: 100%; display: flex; flex-direction: column; gap: 16px; }}
    .debugger-stream {{
      display: flex; align-items: center; gap: 10px; padding: 10px;
      background: #0f172a; border-radius: 8px; border: 1px solid #334155; overflow-x: auto;
    }}
    .tuple-card {{
      background: var(--bg-card); border: 1px solid var(--border); border-radius: 6px;
      padding: 8px 12px; font-family: var(--font-mono); font-size: 0.76rem; min-width: 140px;
      display: flex; flex-direction: column; gap: 4px;
    }}
    .tuple-card.active {{ border-color: var(--accent-blue); background: rgba(56, 189, 248, 0.1); }}
    .tuple-card.passed {{ border-color: var(--accent-emerald); background: rgba(16, 185, 129, 0.1); }}
    .tuple-card.dropped {{ border-color: var(--accent-rose); background: rgba(244, 63, 94, 0.1); opacity: 0.6; text-decoration: line-through; }}
    .pipeline-wire {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; }}
    .wire-box {{ background: var(--bg-card); border: 1px solid var(--border); border-radius: 8px; padding: 12px; text-align: center; }}
    .wire-box-title {{ font-size: 0.75rem; font-weight: 700; color: #94a3b8; margin-bottom: 6px; }}
    .wire-box-value {{ font-family: var(--font-mono); font-size: 0.85rem; font-weight: 700; color: #fff; }}
    .counters-row {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; }}
    .counter-card {{ background: #0f172a; border: 1px solid #334155; border-radius: 6px; padding: 8px 10px; text-align: center; }}
    .counter-num {{ font-size: 1.3rem; font-weight: 800; color: var(--accent-blue); font-family: var(--font-mono); }}
    .counter-label {{ font-size: 0.68rem; color: #94a3b8; text-transform: uppercase; }}
    .code-meta {{
      background: rgba(15, 23, 42, 0.8); border-radius: 6px; padding: 8px 12px;
      margin-bottom: 12px; font-family: var(--font-mono); font-size: 0.74rem; border: 1px solid var(--border);
    }}
    .code-meta-file {{ color: var(--accent-blue); font-weight: 600; margin-bottom: 2px; word-break: break-all; }}
    .code-meta-details {{ color: #94a3b8; display: flex; justify-content: space-between; }}
    .code-viewer {{
      background: #070b14; border: 1px solid var(--border); border-radius: 6px;
      padding: 12px; font-family: var(--font-mono); font-size: 0.75rem; line-height: 1.5;
      color: #cbd5e1; overflow-x: auto; white-space: pre;
    }}
    .code-viewer .kw {{ color: #f43f5e; font-weight: 600; }}
    .code-viewer .type {{ color: #38bdf8; }}
    .code-viewer .str {{ color: #34d399; }}
    .code-viewer .comment {{ color: #64748b; font-style: italic; }}
    .popover {{
      position: absolute; top: 16px; right: 16px; width: 280px;
      background: rgba(30, 41, 59, 0.95); backdrop-filter: blur(8px);
      border: 1px solid var(--accent-blue); border-radius: 8px; padding: 12px;
      box-shadow: 0 8px 24px rgba(0, 0, 0, 0.5); font-size: 0.76rem; z-index: 50; display: none;
    }}
    .popover.active {{ display: block; }}
    .popover-header {{ display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px; border-bottom: 1px solid #475569; padding-bottom: 4px; }}
    .popover-title {{ font-weight: 700; color: #38bdf8; font-size: 0.82rem; }}
    .popover-close {{ background: transparent; border: none; color: #94a3b8; cursor: pointer; font-size: 1rem; }}
    .bottom-drawer {{
      background: var(--bg-surface); border-top: 1px solid var(--border);
      padding: 10px 24px; display: flex; align-items: center; justify-content: space-between;
      font-size: 0.78rem; color: var(--text-muted);
    }}
    .modal-overlay {{
      position: fixed; top: 0; left: 0; right: 0; bottom: 0;
      background: rgba(0, 0, 0, 0.7); backdrop-filter: blur(4px);
      z-index: 200; display: none; align-items: center; justify-content: center; padding: 24px;
    }}
    .modal-overlay.active {{ display: flex; }}
    .modal-content {{
      background: var(--bg-surface); border: 1px solid var(--border); border-radius: 12px;
      width: 100%; max-width: 900px; max-height: 85vh; display: flex; flex-direction: column;
      overflow: hidden; box-shadow: 0 16px 40px rgba(0, 0, 0, 0.6);
    }}
    .modal-header {{ padding: 16px 20px; border-bottom: 1px solid var(--border); display: flex; align-items: center; justify-content: space-between; }}
    .modal-body {{ padding: 20px; overflow-y: auto; }}
    .comp-table {{ width: 100%; border-collapse: collapse; font-size: 0.8rem; margin-top: 10px; }}
    .comp-table th, .comp-table td {{ border: 1px solid var(--border); padding: 10px 12px; text-align: left; }}
    .comp-table th {{ background: rgba(30, 41, 59, 0.8); color: #38bdf8; font-weight: 700; }}
    .comp-table tr:nth-child(even) {{ background: rgba(15, 23, 42, 0.4); }}
  </style>
</head>
<body>
  <header class="app-header">
    <div class="header-top">
      <div class="brand-title">
        <div class="brand-logo">⚡</div>
        <div class="brand-text">
          <h1>Spark SQL 1.3.0 & Catalyst Optimizer <span style="font-size: 0.75rem; font-weight: 500; color: #38bdf8; background: rgba(56, 189, 248, 0.1); padding: 2px 6px; border-radius: 4px;">Forensic Visualizer</span></h1>
          <p>Phân Tích Giải Phẫu 6 Giai Đoạn Thực Thi Truy Vấn & Đột Biến Bộ Nhớ GenericMutableRow (SIGMOD 2015)</p>
        </div>
      </div>
      <div class="badges-row">
        <span class="badge badge-blue">Paper: SIGMOD '15</span>
        <span class="badge badge-emerald">Git Tag: v1.3.0</span>
        <span class="badge badge-purple">Engine: Catalyst Compiler</span>
        <span class="badge badge-amber">Codegen: Scala Quasiquotes</span>
      </div>
    </div>
    <div class="workload-bar">
      <div class="workload-code">
        <span style="color: #94a3b8; font-weight: 700;">WORKLOAD:</span>
        <span class="keyword">val</span> df = sqlContext.sql(<span class="str">"SELECT name, age + 1 FROM people WHERE age > 20"</span>).collect()
      </div>
      <span style="font-size: 0.72rem; color: #64748b;">Table: people (from Case Class Person RDD)</span>
    </div>
    <div class="playback-toolbar">
      <div class="player-buttons">
        <button id="btnFirst" class="btn" title="Về bước đầu (Phím 0)">⏮</button>
        <button id="btnPrev" class="btn" title="Bước trước (Mũi tên Trái)">◀ Trước</button>
        <button id="btnPlay" class="btn btn-primary" title="Tự động chạy / Tạm dừng (Phím Space)">▶ Chạy</button>
        <button id="btnNext" class="btn" title="Bước sau (Mũi tên Phải)">Sau ▶</button>
        <button id="btnLast" class="btn" title="Đến bước cuối (Phím 6)">⏭</button>
      </div>
      <div class="stepper-nav" id="stepperNav"></div>
      <div style="display: flex; align-items: center; gap: 8px;">
        <span style="font-size: 0.74rem; color: #94a3b8;">Tốc độ:</span>
        <select id="speedSelect" class="speed-select">
          <option value="2000">0.5x (Chậm)</option>
          <option value="1200" selected>1.0x (Chuẩn)</option>
          <option value="600">2.0x (Nhanh)</option>
        </select>
        <button id="btnCompare" class="btn btn-accent">⚖ So Sánh Tungsten</button>
      </div>
    </div>
  </header>

  <main class="app-main">
    <section class="panel">
      <div class="panel-header">
        <div class="panel-title"><span>📖</span><span>Bản Thiết Kế Học Thuật</span></div>
        <span id="phaseBadge" class="badge badge-blue">Pha 0 / 6</span>
      </div>
      <div class="panel-body" id="leftPanelContent"></div>
    </section>

    <section class="panel">
      <div class="panel-header">
        <div class="panel-title"><span>🎭</span><span id="stageTitle">Sân Khấu Trực Quan Tương Tác</span></div>
        <div class="stage-tabs">
          <button id="tabAst" class="stage-tab-btn active">🌳 Cây AST</button>
          <button id="tabRam" class="stage-tab-btn">💾 RAM & Mutation</button>
          <button id="tabDebugger" class="stage-tab-btn">⚡ Bộ Mô Phỏng Vi Thể</button>
        </div>
      </div>
      <div class="stage-container">
        <div id="viewAst" style="width: 100%; height: 100%; position: relative;">
          <svg id="svgCanvas" class="svg-canvas" viewBox="0 0 600 360"></svg>
          <div id="nodePopover" class="popover">
            <div class="popover-header">
              <span id="popoverTitle" class="popover-title">Node Title</span>
              <button id="popoverClose" class="popover-close">&times;</button>
            </div>
            <div id="popoverBody" style="color: #cbd5e1; line-height: 1.4;">Popover details...</div>
          </div>
        </div>
        <div id="viewRam" class="memory-view" style="display: none;"></div>
        <div id="viewDebugger" class="debugger-view" style="display: none;"></div>
      </div>
    </section>

    <section class="panel">
      <div class="panel-header">
        <div class="panel-title"><span>🔍</span><span>Thanh Tra Mã Nguồn Spark 1.3.0</span></div>
        <button id="btnCopySnippet" class="btn" style="padding: 2px 8px; font-size: 0.72rem;">Sao chép mã</button>
      </div>
      <div class="panel-body" id="rightPanelContent"></div>
    </section>
  </main>

  <footer class="bottom-drawer">
    <div style="display: flex; align-items: center; gap: 16px;">
      <span><strong>Phím tắt:</strong> [Space] Chạy/Dừng | [← / →] Đổi Pha | [Tab] Đổi Chế Độ Xem | [0-6] Chọn Pha</span>
    </div>
    <div style="display: flex; align-items: center; gap: 12px;">
      <span>Workspace: <code>spark_learning</code> | Thầy Đặng & Đặng Minh Quân</span>
    </div>
  </footer>

  <div id="modalOverlay" class="modal-overlay">
    <div class="modal-content">
      <div class="modal-header">
        <h3 style="font-size: 1.05rem; font-weight: 700; color: #fff; display: flex; align-items: center; gap: 8px;">
          <span>⚖</span> Tiến Hóa Kiến Trúc: Spark 1.3.0 (Quasiquotes) vs Spark 2.x+ (Project Tungsten)
        </h3>
        <button id="modalClose" class="btn" style="padding: 4px 10px;">&times; Đóng</button>
      </div>
      <div class="modal-body">
        <p style="font-size: 0.84rem; color: #cbd5e1; margin-bottom: 14px;">
          Bài báo SIGMOD 2015 mô tả nền móng ban đầu của Spark SQL. Dưới đây là bảng đối chiếu sự lột xác mang tính lịch sử khi Spark chuyển mình sang kỷ nguyên Tungsten:
        </p>
        <table class="comp-table">
          <thead>
            <tr>
              <th>Đặc Điểm Kiến Trúc</th>
              <th>Spark 1.3.0 (SIGMOD 2015)</th>
              <th>Spark 2.x - 3.x (Project Tungsten)</th>
            </tr>
          </thead>
          <tbody>
            <tr>
              <td><strong>Mô Hình Hàng Dữ Liệu</strong></td>
              <td><code>GenericRow</code> và <code>GenericMutableRow</code> trên Java Heap (Object Array).</td>
              <td><code>UnsafeRow</code> định dạng nhị phân thuần (Off-heap / Byte-aligned binary layout), không có Object Header.</td>
            </tr>
            <tr>
              <td><strong>Cơ Chế Sinh Mã (Codegen)</strong></td>
              <td>Scala Quasiquotes sinh mã ở cấp biểu thức (Expression-level Codegen: Projection, Predicate).</td>
              <td>Whole-Stage Code Generation (WSCG): Hợp nhất toàn bộ toán tử trong 1 Stage thành 1 vòng lặp <code>while</code> duy nhất.</td>
            </tr>
            <tr>
              <td><strong>Mô Hình Luồng Dữ Liệu</strong></td>
              <td>Volcano Pull Iterator: <code>next()</code> được gọi xuyên suốt qua các toán tử.</td>
              <td>Push-based Pipeline: Dữ liệu được đẩy vào thanh ghi CPU (Registers) và mảng đệm L1/L2.</td>
            </tr>
            <tr>
              <td><strong>Nghẽn Cổ Chai JVM Bytecode</strong></td>
              <td>Dễ bị vượt ngưỡng giới hạn 64KB kích thước hàm JVM khi biểu thức SQL quá dài.</td>
              <td>Janino Compiler chia nhỏ hàm tự động, xóa bỏ hoàn toàn rào cản 64KB bytecode.</td>
            </tr>
            <tr>
              <td><strong>Khả Năng Truy Vết (Provenance)</strong></td>
              <td>Titian can thiệp vào tầng <code>RDD.iterator()</code> dễ dàng do ranh giới Iterator còn nguyên vẹn.</td>
              <td>Titian thất bại do WSCG xóa nhòa ranh giới Iterator; cần kiến trúc TapExec của PRISM nhúng trực tiếp vào Catalyst.</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>
  </div>

  <script>
    const PHASES = {json.dumps(PHASES_DATA, ensure_ascii=False)};

    let currentPhaseIndex = 0;
    let isPlaying = false;
    let playTimer = null;
    let currentTab = 'ast';

    let debuggerTuples = [
      {{ id: 1, name: "Alice", age: 25, status: "pending" }},
      {{ id: 2, name: "Bob", age: 15, status: "pending" }},
      {{ id: 3, name: "Charlie", age: 30, status: "pending" }},
      {{ id: 4, name: "David", age: 18, status: "pending" }}
    ];
    let debuggerIndex = 0;
    let stats = {{ read: 0, passed: 0, dropped: 0, savedHeap: 0 }};

    const stepperNav = document.getElementById('stepperNav');
    const leftPanel = document.getElementById('leftPanelContent');
    const rightPanel = document.getElementById('rightPanelContent');
    const phaseBadge = document.getElementById('phaseBadge');
    const stageTitle = document.getElementById('stageTitle');
    const svgCanvas = document.getElementById('svgCanvas');
    const nodePopover = document.getElementById('nodePopover');
    const popoverTitle = document.getElementById('popoverTitle');
    const popoverBody = document.getElementById('popoverBody');
    const popoverClose = document.getElementById('popoverClose');

    const tabAst = document.getElementById('tabAst');
    const tabRam = document.getElementById('tabRam');
    const tabDebugger = document.getElementById('tabDebugger');
    const viewAst = document.getElementById('viewAst');
    const viewRam = document.getElementById('viewRam');
    const viewDebugger = document.getElementById('viewDebugger');

    const btnFirst = document.getElementById('btnFirst');
    const btnPrev = document.getElementById('btnPrev');
    const btnPlay = document.getElementById('btnPlay');
    const btnNext = document.getElementById('btnNext');
    const btnLast = document.getElementById('btnLast');
    const speedSelect = document.getElementById('speedSelect');
    const btnCopySnippet = document.getElementById('btnCopySnippet');
    const btnCompare = document.getElementById('btnCompare');
    const modalOverlay = document.getElementById('modalOverlay');
    const modalClose = document.getElementById('modalClose');

    function init() {{
      renderStepper();
      loadPhase(0);
      setupEventListeners();
    }}

    function renderStepper() {{
      stepperNav.innerHTML = '';
      PHASES.forEach((p, idx) => {{
        const pill = document.createElement('div');
        pill.className = `step-pill ${{idx === currentPhaseIndex ? 'active' : ''}}`;
        pill.textContent = p.shortName;
        pill.title = p.name;
        pill.onclick = () => jumpToPhase(idx);
        stepperNav.appendChild(pill);
      }});
    }}

    function updateStepper() {{
      const pills = stepperNav.querySelectorAll('.step-pill');
      pills.forEach((p, idx) => {{
        p.className = 'step-pill';
        if (idx === currentPhaseIndex) {{
          p.classList.add('active');
        }} else if (idx < currentPhaseIndex) {{
          p.classList.add('completed');
        }}
      }});
    }}

    function loadPhase(idx) {{
      if (idx < 0 || idx >= PHASES.length) return;
      currentPhaseIndex = idx;
      const phase = PHASES[idx];

      updateStepper();
      phaseBadge.textContent = `Pha ${{phase.id}} / ${{PHASES.length - 1}}`;
      stageTitle.textContent = `${{phase.name}}: ${{phase.tagline}}`;

      leftPanel.innerHTML = `
        <div class="section-card">
          <div class="section-card-title">💡 Trực Giác Cốt Lõi (Mental Model)</div>
          <div class="bluf-text">${{phase.bluf}}</div>
        </div>

        <div class="section-card">
          <div class="section-card-title">🎯 Mục Tiêu & Bất Biến Kỹ Thuật</div>
          <p style="font-size: 0.8rem; color: #e2e8f0; margin-bottom: 8px;"><strong>Mục tiêu:</strong> ${{phase.goal}}</p>
          <div style="font-family: var(--font-mono); font-size: 0.74rem; background: #0f172a; padding: 8px; border-radius: 4px; color: #38bdf8; white-space: pre-line;">${{phase.invariants}}</div>
          <div style="margin-top: 6px; font-size: 0.75rem; color: #94a3b8; white-space: pre-line;">${{phase.complexity}}</div>
        </div>

        <div class="section-card">
          <div class="section-card-title">⚙ Diễn Biến Cơ Chế Từng Bước</div>
          <ul class="list-steps">
            ${{phase.steps.map(s => `<li>${{s}}</li>`).join('')}}
          </ul>
        </div>

        <div class="section-card">
          <div class="section-card-title">📜 Trích Dẫn Bài Báo SIGMOD '15</div>
          <div class="citation-box">${{phase.paperCitation}}</div>
        </div>

        <div class="section-card">
          <div class="section-card-title" style="color: #fbbf24;">🛡 Phản Biện Thầy Đặng & Bảo Vệ</div>
          <div class="qa-box">
            <div class="qa-question">❓ ${{phase.academicDefense.question}}</div>
            <div class="qa-answer">💬 ${{phase.academicDefense.answer}}</div>
          </div>
        </div>
      `;

      rightPanel.innerHTML = `
        <div class="code-meta">
          <div class="code-meta-file">📁 ${{phase.fileCoords.file}}</div>
          <div class="code-meta-details">
            <span>Class: <strong>${{phase.fileCoords.class}}</strong></span>
            <span>Lines: <strong>${{phase.fileCoords.lines}}</strong></span>
          </div>
          <div style="color: #64748b; font-size: 0.7rem; margin-top: 4px;">Method: <code>${{phase.fileCoords.method}}</code></div>
        </div>
        <div class="code-viewer" id="currentCodeSnippet">${{highlightScala(phase.fileCoords.snippet)}}</div>
      `;

      renderSvgTree(phase);
      renderRamView(phase);
      renderDebuggerView();
    }}

    function renderSvgTree(phase) {{
      svgCanvas.innerHTML = '';
      nodePopover.classList.remove('active');

      const nodes = phase.astNodes || [];
      const edges = phase.astEdges || [];

      const defs = document.createElementNS('http://www.w3.org/2000/svg', 'defs');
      defs.innerHTML = `
        <marker id="arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto">
          <path d="M 0 0 L 10 5 L 0 10 z" fill="#64748b" />
        </marker>
      `;
      svgCanvas.appendChild(defs);

      edges.forEach(e => {{
        const fromNode = nodes.find(n => n.id === e.from);
        const toNode = nodes.find(n => n.id === e.to);
        if (!fromNode || !toNode) return;

        const line = document.createElementNS('http://www.w3.org/2000/svg', 'line');
        line.setAttribute('x1', fromNode.x);
        line.setAttribute('y1', fromNode.y + 24);
        line.setAttribute('x2', toNode.x);
        line.setAttribute('y2', toNode.y - 24);
        line.setAttribute('stroke', e.dashed ? '#a855f7' : '#64748b');
        line.setAttribute('stroke-width', '2');
        if (e.dashed) line.setAttribute('stroke-dasharray', '5,5');
        line.setAttribute('marker-end', 'url(#arrow)');
        svgCanvas.appendChild(line);

        if (e.label) {{
          const text = document.createElementNS('http://www.w3.org/2000/svg', 'text');
          text.setAttribute('x', (fromNode.x + toNode.x) / 2 + 10);
          text.setAttribute('y', (fromNode.y + toNode.y) / 2);
          text.setAttribute('fill', '#94a3b8');
          text.setAttribute('font-size', '10');
          text.setAttribute('font-family', 'var(--font-mono)');
          text.textContent = e.label;
          svgCanvas.appendChild(text);
        }}
      }});

      nodes.forEach(n => {{
        const g = document.createElementNS('http://www.w3.org/2000/svg', 'g');
        g.setAttribute('transform', `translate(${{n.x - 120}}, ${{n.y - 24}})`);
        g.style.cursor = 'pointer';

        let strokeColor = '#38bdf8';
        let fillColor = '#1e293b';
        let strokeDash = 'none';

        if (n.type === 'unresolved') {{ strokeColor = '#f59e0b'; strokeDash = '4,4'; }}
        else if (n.type === 'optimized') {{ strokeColor = '#10b981'; }}
        else if (n.type === 'physical') {{ strokeColor = '#a855f7'; }}
        else if (n.type === 'codegen') {{ strokeColor = '#ec4899'; }}
        else if (n.type === 'memory') {{ strokeColor = '#10b981'; fillColor = '#064e3b'; }}
        else if (n.type === 'result') {{ strokeColor = '#fbbf24'; fillColor = '#78350f'; }}

        g.innerHTML = `
          <rect width="240" height="48" rx="8" fill="${{fillColor}}" stroke="${{strokeColor}}" stroke-width="2" stroke-dasharray="${{strokeDash}}" />
          <text x="12" y="20" fill="#fff" font-weight="700" font-size="12" font-family="var(--font-sans)">${{escapeXml(n.label)}}</text>
          <text x="12" y="36" fill="#94a3b8" font-size="10" font-family="var(--font-mono)">${{escapeXml(n.sub || '')}}</text>
        `;

        g.onclick = (evt) => {{
          evt.stopPropagation();
          showNodeDetails(n, phase);
        }};

        svgCanvas.appendChild(g);
      }});
    }}

    function showNodeDetails(node, phase) {{
      popoverTitle.textContent = node.label;
      popoverBody.innerHTML = `
        <div style="margin-bottom: 6px;"><span style="color: #94a3b8;">Loại Node:</span> <strong style="color: #38bdf8;">${{node.type.toUpperCase()}}</strong></div>
        <div style="margin-bottom: 6px;"><span style="color: #94a3b8;">Chi tiết:</span> <code>${{node.sub || 'N/A'}}</code></div>
        <div style="margin-bottom: 6px;"><span style="color: #94a3b8;">Giai đoạn:</span> <span>${{phase.name}}</span></div>
        <div style="margin-bottom: 6px;"><span style="color: #94a3b8;">Lớp JVM:</span> <code style="font-size: 0.7rem;">${{phase.fileCoords.class}}</code></div>
      `;
      nodePopover.classList.add('active');
    }}

    function renderRamView(phase) {{
      const isCodegenOrExec = phase.id >= 5;

      viewRam.innerHTML = `
        <div style="display: flex; justify-content: space-between; align-items: center;">
          <h4 style="color: #fff; font-size: 0.95rem;">Cấu Trúc Bộ Nhớ RAM JVM (Driver vs Executor Partition)</h4>
          <span class="badge ${{isCodegenOrExec ? 'badge-emerald' : 'badge-amber'}}">
            ${{isCodegenOrExec ? 'Reusable Row Active (0 GC Pause)' : 'Chưa Khởi Tạo Row'}}
          </span>
        </div>

        <div class="heap-grid">
          <div class="heap-card">
            <div class="heap-card-title">
              <span>Driver JVM Heap</span>
              <code style="font-size: 0.7rem; color: #94a3b8;">Master Node</code>
            </div>
            <div class="ram-block">
              <div class="ram-header"><span>Object Reference</span><span>Type / Address</span></div>
              <div class="ram-slot">
                <span class="ram-slot-label">sqlContext.catalog</span>
                <span class="ram-slot-value" style="color: #38bdf8;">SimpleCatalog</span>
              </div>
              <div class="ram-slot">
                <span class="ram-slot-label">catalog("people")</span>
                <span class="ram-slot-value" style="color: #a855f7;">LogicalRDD</span>
              </div>
              <div class="ram-slot" id="driverResultSlot">
                <span class="ram-slot-label">Final Result Buffer</span>
                <span class="ram-slot-value" style="color: #fbbf24;">${{phase.id === 6 ? 'Array(Row("Alice", 26))' : 'None (Lazy)'}}</span>
              </div>
            </div>
          </div>

          <div class="heap-card">
            <div class="heap-card-title">
              <span>Executor JVM Heap (Partition 0)</span>
              <code style="font-size: 0.7rem; color: #10b981;">Worker Node</code>
            </div>
            <div class="ram-block">
              <div class="ram-header"><span>Reusable Instance</span><span>Slot Index & Primitive</span></div>
              <div style="margin-bottom: 8px; font-size: 0.73rem; color: #64748b;">
                Đối tượng duy nhất: <code>GenericMutableRow</code> @ <span style="color: #38bdf8;">0x7F9A2B10</span>
              </div>
              <div class="ram-slot" id="slot0">
                <span class="ram-slot-label">values(0) [name: String]</span>
                <span class="ram-slot-value" id="val0">${{phase.id === 6 ? '"Alice"' : 'null'}}</span>
              </div>
              <div class="ram-slot" id="slot1">
                <span class="ram-slot-label">values(1) [age + 1: Int]</span>
                <span class="ram-slot-value" id="val1">${{phase.id === 6 ? '26' : '0'}}</span>
              </div>
              <div style="margin-top: 12px; display: flex; gap: 8px;">
                <button class="btn btn-accent" style="flex: 1; font-size: 0.75rem;" onclick="simulateRowMutation('Alice', 25)">
                  Đột biến với Alice (25)
                </button>
                <button class="btn" style="flex: 1; font-size: 0.75rem; border-color: #f43f5e; color: #f43f5e;" onclick="simulateRowMutation('Bob', 15)">
                  Đột biến với Bob (15)
                </button>
              </div>
            </div>
          </div>
        </div>

        <div class="section-card" style="margin-top: 10px;">
          <div class="section-card-title" style="color: #34d399;">💎 Tại Sao Reusable Row Triệt Tiêu Được 100% GC Churn?</div>
          <p style="font-size: 0.8rem; color: #cbd5e1; line-height: 1.5;">
            Trong mô hình Shark / Hive truyền thống, với 1 triệu dòng dữ liệu, JVM phải cấp phát 1 triệu đối tượng <code>GenericRow</code> mới trên Heap. Khi phân vùng tính toán xong, 1 triệu đối tượng này thành rác, buộc Java Garbage Collector phải kích hoạt Stop-the-World pause để dọn dẹp.<br>
            Với <strong>Reusable Row Pattern</strong> của Spark 1.3.0, chỉ <strong>1 thực thể GenericMutableRow duy nhất</strong> được tạo trong <code>mapPartitions</code>. Mọi dòng dữ liệu đều ghi đè trực tiếp lên mảng <code>values</code> của đối tượng này. Áp lực rác bộ nhớ giảm xuống bằng 0!
          </p>
        </div>
      `;
    }}

    window.simulateRowMutation = function(name, age) {{
      const slot0 = document.getElementById('slot0');
      const slot1 = document.getElementById('slot1');
      const val0 = document.getElementById('val0');
      const val1 = document.getElementById('val1');

      if (age > 20) {{
        val0.textContent = `"${{name}}"`;
        val1.textContent = `${{age + 1}}`;
        slot0.classList.remove('mutated');
        slot1.classList.remove('mutated');
        void slot0.offsetWidth;
        void slot1.offsetWidth;
        slot0.classList.add('mutated');
        slot1.classList.add('mutated');
        alert(`Bản ghi ${{name}} (tuổi ${{age}}) THỎA MÃN Filter (age > 20)!\\nGenericMutableRow ghi đè thành công:\\nvalues(0) = "${{name}}"\\nvalues(1) = ${{age + 1}}`);
      }} else {{
        alert(`Bản ghi ${{name}} (tuổi ${{age}}) BỊ LOẠI BỎ tại Filter (age > 20 là False)!\\nToán tử Project không bao giờ được gọi.\\nGenericMutableRow trong RAM giữ nguyên, không tiêu tốn thêm 1 chu kỳ CPU nào!`);
      }}
    }};

    function renderDebuggerView() {{
      viewDebugger.innerHTML = `
        <div style="display: flex; justify-content: space-between; align-items: center;">
          <h4 style="color: #fff; font-size: 0.95rem;">Bộ Mô Phỏng Vi Thể (Tuple Stream Micro-Debugger)</h4>
          <div style="display: flex; gap: 8px;">
            <button class="btn btn-primary" style="font-size: 0.75rem;" onclick="stepTupleStream()">▶ Đẩy 1 Bản Ghi</button>
            <button class="btn" style="font-size: 0.75rem;" onclick="runAllTupleStream()">⏭ Chạy Hết</button>
            <button class="btn" style="font-size: 0.75rem;" onclick="resetTupleStream()">⏮ Tái Lập</button>
          </div>
        </div>

        <div class="debugger-stream" id="tupleStreamQueue">
          ${{debuggerTuples.map((t, idx) => `
            <div class="tuple-card ${{t.status}} ${{idx === debuggerIndex ? 'active' : ''}}">
              <div style="display: flex; justify-content: space-between;">
                <strong>${{t.name}}</strong>
                <span>age: ${{t.age}}</span>
              </div>
              <div style="font-size: 0.68rem; color: #94a3b8;">status: ${{t.status.toUpperCase()}}</div>
            </div>
          `).join('')}}
        </div>

        <div class="pipeline-wire">
          <div class="wire-box">
            <div class="wire-box-title">1. PhysicalRDD (Scan)</div>
            <div class="wire-box-value" id="wireScan">-</div>
          </div>
          <div class="wire-box">
            <div class="wire-box-title">2. Filter (age > 20)</div>
            <div class="wire-box-value" id="wireFilter">-</div>
          </div>
          <div class="wire-box">
            <div class="wire-box-title">3. Project (name, age + 1)</div>
            <div class="wire-box-value" id="wireProject">-</div>
          </div>
          <div class="wire-box">
            <div class="wire-box-title">4. Driver Materialization</div>
            <div class="wire-box-value" id="wireResult">-</div>
          </div>
        </div>

        <div class="counters-row">
          <div class="counter-card">
            <div class="counter-num" id="cntRead">${{stats.read}}</div>
            <div class="counter-label">Tuples Đã Đọc</div>
          </div>
          <div class="counter-card">
            <div class="counter-num" style="color: #10b981;" id="cntPassed">${{stats.passed}}</div>
            <div class="counter-label">Vượt Qua Filter</div>
          </div>
          <div class="counter-card">
            <div class="counter-num" style="color: #f43f5e;" id="cntDropped">${{stats.dropped}}</div>
            <div class="counter-label">Bị Loại Bỏ</div>
          </div>
          <div class="counter-card">
            <div class="counter-num" style="color: #fbbf24;" id="cntSaved">${{stats.savedHeap}}</div>
            <div class="counter-label">Heap Objects Saved</div>
          </div>
        </div>

        <div style="display: flex; gap: 8px; background: #0f172a; padding: 10px; border-radius: 8px; border: 1px solid #334155;">
          <input type="text" id="customName" placeholder="Tên (ví dụ: Eve)" class="speed-select" style="flex: 2; padding: 6px;" />
          <input type="number" id="customAge" placeholder="Tuổi (ví dụ: 28)" class="speed-select" style="flex: 1; padding: 6px;" />
          <button class="btn btn-accent" onclick="addCustomTuple()">+ Thêm Bản Ghi</button>
        </div>
      `;
    }}

    window.stepTupleStream = function() {{
      if (debuggerIndex >= debuggerTuples.length) {{
        alert("Đã duyệt hết các bản ghi trong luồng! Bấm 'Tái Lập' để chạy lại.");
        return;
      }}

      const tuple = debuggerTuples[debuggerIndex];
      stats.read++;
      document.getElementById('wireScan').textContent = `${{tuple.name}} (${{tuple.age}})`;

      if (tuple.age > 20) {{
        tuple.status = 'passed';
        stats.passed++;
        stats.savedHeap++;
        document.getElementById('wireFilter').innerHTML = `<span style="color: #10b981;">TRUE (Pass)</span>`;
        document.getElementById('wireProject').innerHTML = `<span style="color: #38bdf8;">("${{tuple.name}}", ${{tuple.age + 1}})</span>`;
        document.getElementById('wireResult').innerHTML = `<span style="color: #fbbf24;">Materialized</span>`;
      }} else {{
        tuple.status = 'dropped';
        stats.dropped++;
        document.getElementById('wireFilter').innerHTML = `<span style="color: #f43f5e;">FALSE (Dropped)</span>`;
        document.getElementById('wireProject').textContent = `[Skipped]`;
        document.getElementById('wireResult').textContent = `[No output]`;
      }}

      debuggerIndex++;
      updateDebuggerUI();
    }};

    window.runAllTupleStream = function() {{
      while (debuggerIndex < debuggerTuples.length) {{
        stepTupleStream();
      }}
    }};

    window.resetTupleStream = function() {{
      debuggerIndex = 0;
      stats = {{ read: 0, passed: 0, dropped: 0, savedHeap: 0 }};
      debuggerTuples.forEach(t => t.status = 'pending');
      renderDebuggerView();
    }};

    window.addCustomTuple = function() {{
      const nameInput = document.getElementById('customName');
      const ageInput = document.getElementById('customAge');
      const name = nameInput.value.trim() || 'CustomUser';
      const age = parseInt(ageInput.value) || 22;

      debuggerTuples.push({{
        id: debuggerTuples.length + 1,
        name: name,
        age: age,
        status: 'pending'
      }});

      nameInput.value = '';
      ageInput.value = '';
      renderDebuggerView();
    }};

    function updateDebuggerUI() {{
      document.getElementById('cntRead').textContent = stats.read;
      document.getElementById('cntPassed').textContent = stats.passed;
      document.getElementById('cntDropped').textContent = stats.dropped;
      document.getElementById('cntSaved').textContent = stats.savedHeap;

      const queue = document.getElementById('tupleStreamQueue');
      if (queue) {{
        queue.innerHTML = debuggerTuples.map((t, idx) => `
          <div class="tuple-card ${{t.status}} ${{idx === debuggerIndex ? 'active' : ''}}">
            <div style="display: flex; justify-content: space-between;">
              <strong>${{t.name}}</strong>
              <span>age: ${{t.age}}</span>
            </div>
            <div style="font-size: 0.68rem; color: #94a3b8;">status: ${{t.status.toUpperCase()}}</div>
          </div>
        `).join('');
      }}
    }}

    function switchTab(tabName) {{
      currentTab = tabName;
      tabAst.classList.toggle('active', tabName === 'ast');
      tabRam.classList.toggle('active', tabName === 'ram');
      tabDebugger.classList.toggle('active', tabName === 'debugger');

      viewAst.style.display = tabName === 'ast' ? 'block' : 'none';
      viewRam.style.display = tabName === 'ram' ? 'block' : 'none';
      viewDebugger.style.display = tabName === 'debugger' ? 'block' : 'none';
    }}

    function jumpToPhase(idx) {{
      loadPhase(idx);
    }}

    function nextPhase() {{
      if (currentPhaseIndex < PHASES.length - 1) {{
        jumpToPhase(currentPhaseIndex + 1);
      }} else {{
        pause();
      }}
    }}

    function prevPhase() {{
      if (currentPhaseIndex > 0) {{
        jumpToPhase(currentPhaseIndex - 1);
      }}
    }}

    function togglePlay() {{
      if (isPlaying) {{
        pause();
      }} else {{
        play();
      }}
    }}

    function play() {{
      isPlaying = true;
      btnPlay.textContent = '⏸ Tạm Dừng';
      btnPlay.classList.add('btn-accent');
      btnPlay.classList.remove('btn-primary');

      const speed = parseInt(speedSelect.value) || 1200;
      playTimer = setInterval(() => {{
        if (currentPhaseIndex < PHASES.length - 1) {{
          nextPhase();
        }} else {{
          pause();
        }}
      }}, speed);
    }}

    function pause() {{
      isPlaying = false;
      btnPlay.textContent = '▶ Chạy';
      btnPlay.classList.remove('btn-accent');
      btnPlay.classList.add('btn-primary');
      if (playTimer) clearInterval(playTimer);
    }}

    function setupEventListeners() {{
      btnFirst.onclick = () => jumpToPhase(0);
      btnPrev.onclick = prevPhase;
      btnPlay.onclick = togglePlay;
      btnNext.onclick = nextPhase;
      btnLast.onclick = () => jumpToPhase(PHASES.length - 1);

      tabAst.onclick = () => switchTab('ast');
      tabRam.onclick = () => switchTab('ram');
      tabDebugger.onclick = () => switchTab('debugger');

      popoverClose.onclick = () => nodePopover.classList.remove('active');
      document.body.onclick = () => nodePopover.classList.remove('active');

      btnCopySnippet.onclick = () => {{
        const snippet = PHASES[currentPhaseIndex].fileCoords.snippet;
        navigator.clipboard.writeText(snippet).then(() => {{
          btnCopySnippet.textContent = '✓ Đã sao chép!';
          setTimeout(() => btnCopySnippet.textContent = 'Sao chép mã', 1500);
        }});
      }};

      btnCompare.onclick = () => modalOverlay.classList.add('active');
      modalClose.onclick = () => modalOverlay.classList.remove('active');
      modalOverlay.onclick = (e) => {{
        if (e.target === modalOverlay) modalOverlay.classList.remove('active');
      }};

      window.addEventListener('keydown', (e) => {{
        if (e.target.tagName === 'INPUT' || e.target.tagName === 'SELECT') return;

        if (e.code === 'Space') {{
          e.preventDefault();
          togglePlay();
        }} else if (e.code === 'ArrowRight') {{
          e.preventDefault();
          nextPhase();
        }} else if (e.code === 'ArrowLeft') {{
          e.preventDefault();
          prevPhase();
        }} else if (e.code === 'Tab') {{
          e.preventDefault();
          if (currentTab === 'ast') switchTab('ram');
          else if (currentTab === 'ram') switchTab('debugger');
          else switchTab('ast');
        }} else if (e.key >= '0' && e.key <= '6') {{
          const num = parseInt(e.key);
          if (num < PHASES.length) jumpToPhase(num);
        }} else if (e.code === 'Escape') {{
          nodePopover.classList.remove('active');
          modalOverlay.classList.remove('active');
        }}
      }});
    }}

    function escapeXml(unsafe) {{
      return unsafe.replace(/[<>&'"]/g, c => {{
        switch (c) {{
          case '<': return '&lt;';
          case '>': return '&gt;';
          case '&': return '&amp;';
          case '\\'': return '&apos;';
          case '"': return '&quot;';
        }}
      }});
    }}

    function highlightScala(code) {{
      if (!code) return '';
      let escaped = escapeXml(code);
      escaped = escaped.replace(/\\b(def|val|var|class|object|trait|extends|new|override|lazy|protected|private|case|match|if|else|while|true|false|null|return)\\b/g, '<span class="kw">$1</span>');
      escaped = escaped.replace(/\\b(DataFrame|LogicalPlan|SparkPlan|SQLContext|RDD|Row|StructType|DataType|IntegerType|StringType|MutableRow|GenericMutableRow|MutableProjection)\\b/g, '<span class="type">$1</span>');
      escaped = escaped.replace(/(".*?")/g, '<span class="str">$1</span>');
      escaped = escaped.replace(/(\\/\\/.*$)/gm, '<span class="comment">$1</span>');
      escaped = escaped.replace(/(val resuableProjection = buildProjection\\(\\)|mutableRow)/g, '<span style="background: rgba(16, 185, 129, 0.25); color: #34d399; font-weight: 700; padding: 0 4px; border-radius: 2px;">$1</span>');
      return escaped;
    }}

    init();
  </script>
</body>
</html>
"""

with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
    f.write(html_content)

file_size = os.path.getsize(OUTPUT_FILE)
print(f"SUCCESS: Generated {OUTPUT_FILE} ({file_size:,} bytes)")
