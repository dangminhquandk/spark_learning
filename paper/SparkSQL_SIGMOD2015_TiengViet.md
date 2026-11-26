# Spark SQL: Xử Lý Dữ Liệu Quan Hệ Trong Apache Spark

## (Spark SQL: Relational Data Processing in Spark)

> **Tác giả:** Michael Armbrust, Reynold S. Xin, Cheng Lian, Yin Huai, Davies Liu, Joseph K. Bradley, Xiangrui Meng, Tomer Kaftan, Michael J. Franklin, Ali Ghodsi, Matei Zaharia
> **Đơn vị:** Databricks Inc., AMPLab (Đại học California, Berkeley - UC Berkeley), MIT CSAIL
> **Xuất bản tại:** *Proceedings of the 2015 ACM SIGMOD International Conference on Management of Data (SIGMOD '15)*, Melbourne, Victoria, Australia, 2015.
> **Bản dịch học thuật:** Đầy đủ, chuẩn hóa thuật ngữ chuyên ngành đối chiếu song ngữ (Vietnamese Academic Translation with Inline English Terminology).

---

## Tóm Tắt (Abstract)

**Spark SQL** là một module mới trong Apache Spark nhằm tích hợp xử lý dữ liệu quan hệ (**relational processing**) với giao diện lập trình hàm (**functional programming API**) sẵn có của Spark. Được xây dựng dựa trên kinh nghiệm từ dự án **Shark** trước đó, Spark SQL cho phép các lập trình viên Spark tận dụng những ưu điểm vượt trội của mô hình xử lý quan hệ (ví dụ: các câu truy vấn khai báo - *declarative queries* và định dạng lưu trữ tối ưu hóa - *optimized storage*), đồng thời cho phép người dùng SQL triệu gọi các thư viện phân tích phức tạp trong Spark (chẳng hạn như học máy - *machine learning*).

So với các hệ thống tiền nhiệm, Spark SQL mang lại **hai đóng góp kỹ thuật cốt lõi**:

1. **Thứ nhất**, hệ thống cung cấp sự tích hợp chặt chẽ hơn nhiều giữa xử lý quan hệ và xử lý thủ tục (**procedural processing**), thông qua một giao diện **DataFrame API** dạng khai báo nhưng lồng ghép liền mạch với mã nguồn thủ tục của Spark.
2. **Thứ hai**, hệ thống bao gồm một bộ tối ưu hóa có khả năng mở rộng cao mang tên **Catalyst**, được xây dựng dựa trên các tính năng của ngôn ngữ lập trình Scala, giúp dễ dàng bổ sung các luật tối ưu hóa có thể kết hợp (**composable rules**), kiểm soát việc sinh mã thực thi (**code generation**), và định nghĩa các điểm mở rộng (**extension points**).

Sử dụng Catalyst, chúng tôi đã xây dựng một loạt các tính năng phong phú (chẳng hạn như suy luận lược đồ schema cho định dạng JSON, các kiểu dữ liệu chuyên biệt cho học máy, và liên kết truy vấn phân tán tới các cơ sở dữ liệu bên ngoài) được may đo riêng cho các nhu cầu phức tạp của phân tích dữ liệu hiện đại. Chúng tôi nhìn nhận Spark SQL như một bước tiến hóa quan trọng của cả mảng "SQL-trên-Spark" lẫn bản thân nền tảng lõi của Spark, mang lại các API và cơ chế tối ưu hóa phong phú hơn nhưng vẫn bảo toàn trọn vẹn những ưu việt của mô hình lập trình phân tán trong Spark.

---

## 1. Giới Thiệu (Introduction)

Các ứng dụng dữ liệu lớn (**big data applications**) đòi hỏi sự kết hợp phức tạp của nhiều kỹ thuật xử lý, nguồn dữ liệu và định dạng lưu trữ khác nhau. Những hệ thống đầu tiên được thiết kế cho các khối lượng công việc này, chẳng hạn như **MapReduce**, cung cấp cho người dùng một giao diện lập trình hướng thủ tục (**procedural programming interface**) mạnh mẽ nhưng ở cấp độ rất thấp (**low-level**). Việc lập trình trên các hệ thống như vậy rất nặng nề và đòi hỏi người dùng phải **tự tối ưu hóa thủ công bằng tay** mới đạt được hiệu năng cao. Hệ quả là, hàng loạt hệ thống mới đã tìm cách mang lại trải nghiệm năng suất hơn cho người dùng bằng cách cung cấp các giao diện mang tính quan hệ (**relational interfaces**) cho dữ liệu lớn. Các hệ thống như **Pig, Hive, Dremel và Shark** [29, 36, 25, 38] đều tận dụng các câu truy vấn dạng khai báo (**declarative queries**) để mang lại khả năng tự động tối ưu hóa phong phú hơn.

Mặc dù sự phổ biến của các hệ thống quan hệ cho thấy người dùng thường ưa chuộng việc viết các câu truy vấn khai báo, nhưng cách tiếp cận quan hệ đơn thuần là **chưa đủ** cho nhiều ứng dụng dữ liệu lớn:

* **Thứ nhất**, người dùng muốn thực hiện các tác vụ trích xuất, biến đổi và nạp dữ liệu (**ETL**) đến và đi từ các nguồn dữ liệu bán cấu trúc (**semi-structured**) hoặc phi cấu trúc (**unstructured**), đòi hỏi phải viết mã tùy biến (**custom code**).
* **Thứ hai**, người dùng muốn thực hiện các tác vụ phân tích nâng cao, chẳng hạn như học máy (**machine learning**) và xử lý đồ thị (**graph processing**), vốn là những bài toán cực kỳ khó biểu diễn trong các hệ thống quan hệ thuần túy.

Trong thực tế, chúng tôi quan sát thấy rằng hầu hết các đường ống dẫn dữ liệu (**data pipelines**) đều được diễn đạt lý tưởng nhất bằng sự kết hợp giữa cả **truy vấn quan hệ** và các **thuật toán thủ tục phức tạp**. Đáng tiếc là hai lớp hệ thống này — quan hệ và thủ tục — từ trước đến nay phần lớn vẫn tồn tại tách biệt (**largely disjoint**), buộc người dùng phải lựa chọn dứt khoát một trong hai mô hình.

Bài báo này mô tả nỗ lực của chúng tôi nhằm kết hợp cả hai mô hình trong **Spark SQL**, một thành phần mới cốt lõi trong Apache Spark [39]. Spark SQL được kế thừa và phát triển từ nỗ lực làm SQL-trên-Spark trước đây của chúng tôi mang tên **Shark**. Thay vì ép buộc người dùng phải lựa chọn giữa API quan hệ hoặc API thủ tục, Spark SQL cho phép người dùng **trộn lẫn cả hai một cách liền mạch**.

Spark SQL thu hẹp khoảng cách giữa hai mô hình thông qua **hai đóng góp chính**:

1. **DataFrame API**: Cung cấp giao diện thực hiện các phép toán quan hệ trên cả nguồn dữ liệu bên ngoài lẫn các tập hợp phân tán có sẵn của Spark. API này tương tự như khái niệm `data.frame` phổ biến trong ngôn ngữ R [32], nhưng **được đánh giá theo cơ chế trì hoãn (lazy evaluation)** để có thể thực hiện các tối ưu hóa quan hệ.
2. **Bộ tối ưu hóa Catalyst**: Để hỗ trợ dải rộng các nguồn dữ liệu và giải thuật trong dữ liệu lớn, Spark SQL giới thiệu một bộ tối ưu hóa mở rộng mới mang tên Catalyst, giúp dễ dàng bổ sung các nguồn dữ liệu, luật tối ưu hóa và các kiểu dữ liệu cho các lĩnh vực như học máy.

**DataFrame API** mang lại sự tích hợp phong phú giữa mô hình quan hệ và thủ tục trong các chương trình Spark. DataFrames là các tập hợp bản ghi có cấu trúc (**collections of structured records**) có thể thao tác bằng API thủ tục của Spark, hoặc sử dụng các API quan hệ mới cho phép tối ưu hóa mạnh mẽ hơn. Chúng có thể được tạo trực tiếp từ các tập hợp phân tán chứa đối tượng Java/Python có sẵn của Spark, mở ra khả năng xử lý quan hệ ngay trong các chương trình Spark hiện hữu. Các thành phần khác của Spark, chẳng hạn như thư viện học máy (MLlib), cũng nhận đầu vào và sản sinh đầu ra là DataFrames.

DataFrames thuận tiện và hiệu quả hơn API thủ tục của Spark trong nhiều tình huống phổ biến:

* Chúng giúp dễ dàng tính toán nhiều phép gom nhóm tổng hợp (**multiple aggregates**) trong một lượt quét bằng một câu lệnh SQL, điều vốn rất khó biểu diễn trong các API hàm truyền thống.
* Chúng tự động lưu trữ dữ liệu dưới **định dạng cột (columnar format)**, nhỏ gọn hơn đáng kể so với các đối tượng Java/Python thuần túy.
* Cuối cùng, không giống như các API dataframe hiện có trong R và Python, các thao tác DataFrame trong Spark SQL đều đi qua một trình tối ưu hóa quan hệ là **Catalyst**.

Để hỗ trợ đa dạng nguồn dữ liệu và khối lượng công việc phân tích, chúng tôi thiết kế bộ tối ưu hóa truy vấn có thể mở rộng **Catalyst**. Catalyst tận dụng các tính năng của ngôn ngữ lập trình Scala, chẳng hạn như so khớp mẫu (**pattern-matching**), để biểu diễn các luật có thể kết hợp trong một ngôn ngữ Turing-hoàn chỉnh. Nó cung cấp một khung làm việc tổng quát để **biến đổi các cấu trúc cây (tree transformations)**, được chúng tôi sử dụng để thực hiện:

* Phân tích cú pháp ngữ nghĩa (**Analysis**).
* Lập kế hoạch truy vấn (**Planning**).
* Sinh mã máy tại thời điểm thực thi (**Runtime Code Generation**).

Thông qua khung làm việc này, Catalyst có thể mở rộng với các nguồn dữ liệu mới (bao gồm dữ liệu bán cấu trúc như JSON và các kho lưu trữ "thông minh" hỗ trợ đẩy bộ lọc xuống - ví dụ HBase); mở rộng với các hàm do người dùng định nghĩa (**UDFs**); và các kiểu dữ liệu người dùng tự định nghĩa (**UDTs**).

Spark SQL được phát hành chính thức vào tháng 5 năm 2014 và là một trong những thành phần phát triển sôi động nhất trong Spark, được triển khai trên các cụm máy chủ lên tới 8.000 nodes với hơn 100 PB dữ liệu. Về mặt hiệu năng, Spark SQL đạt tốc độ nhanh hơn tới **$10\times$** và tiết kiệm bộ nhớ hơn đáng kể so với mã nguồn Spark thô.

---

## 2. Bối Cảnh và Mục Tiêu (Background and Goals)

### 2.1. Tổng quan về Spark (Spark Overview)

Apache Spark là một công cụ tính toán cụm đa năng (**general-purpose cluster computing engine**) với các API bằng Scala, Java và Python cùng các thư viện cho xử lý luồng (**streaming**), xử lý đồ thị (**graph processing**) và học máy (**machine learning**).

Spark cung cấp một API lập trình hàm tương tự như DryadLINQ, nơi người dùng thao tác trên các tập hợp phân tán gọi là **Tập dữ liệu phân tán có khả năng phục hồi** (**RDD** - *Resilient Distributed Datasets*) [39]. Mỗi RDD là một tập hợp các đối tượng Java hoặc Python được phân vùng (**partitioned**) trên khắp cụm máy chủ. RDD có thể thao tác thông qua các phép toán như `map`, `filter`, và `reduce`, tiếp nhận các hàm trong ngôn ngữ lập trình và vận chuyển chúng tới các máy tính trên cụm.

Ví dụ:

```scala
val lines = spark.textFile("hdfs://...")
val errors = lines.filter(s => s.contains("ERROR"))
println(errors.count())
```

* **Khả năng chịu lỗi (Fault-Tolerance):** RDD có khả năng tự phục hồi dữ liệu bị mất bằng cách sử dụng **đồ thị phả hệ của RDD (lineage graph)** — chạy lại các phép toán như `filter` ở trên để tái tạo các phân vùng bị thiếu.
* **Bộ nhớ đệm (Caching):** RDD có thể được lưu rõ ràng trên bộ nhớ RAM hoặc đĩa để phục vụ các thuật toán lặp.
* **Cơ chế đánh giá trì hoãn (Lazy Evaluation):** Mỗi RDD đại diện cho một "kế hoạch logic" để tính toán tập dữ liệu, nhưng Spark chờ cho đến khi có một thao tác xuất kết quả (như `count`) mới bắt đầu khởi chạy tính toán. Điều này cho phép động cơ thực hiện một số tối ưu hóa truy vấn đơn giản, chẳng hạn như gom ống các phép toán (**pipelining operations**) — ví dụ vừa đọc dòng từ HDFS vừa áp dụng bộ lọc và đếm, không cần lưu trữ trung gian `lines` và `errors`.

> [!WARNING]
> **Hạn chế cốt tử của RDD:**
> Mặc dù tối ưu hóa pipelining của RDD rất hữu ích, nhưng nó **bị giới hạn nghiêm ngặt** vì động cơ Spark **hoàn toàn không hiểu cấu trúc bên trong của dữ liệu trong RDD** (vốn là các đối tượng Java/Python tùy ý - opaque objects) cũng như **không hiểu ngữ nghĩa của các hàm người dùng** (vốn chứa mã thực thi tùy ý đóng kín).

### 2.2. Các hệ thống quan hệ trước đây trên Spark (Shark)

Nỗ lực đầu tiên nhằm xây dựng giao diện quan hệ trên Spark là **Shark** [38], hệ thống sửa đổi Apache Hive để chạy trên Spark và áp dụng các tối ưu hóa RDBMS truyền thống (như xử lý dạng cột). Tuy nhiên, Shark gặp phải 3 thách thức lớn:

1. Shark chỉ dùng để truy vấn dữ liệu ngoài lưu trong Hive Catalog, không thể truy vấn dữ liệu bên trong chương trình Spark (ví dụ trên RDD `errors` tạo ra ở trên).
2. Cách duy nhất để gọi Shark là ghép chuỗi SQL dạng văn bản (`string`), rất bất tiện và dễ phát sinh lỗi khi lập trình module.
3. Bộ tối ưu hóa của Hive được thiết kế riêng cho MapReduce và rất khó mở rộng để hỗ trợ các kiểu dữ liệu mới cho học máy.

### 2.3. Mục tiêu của Spark SQL (Goals for Spark SQL)

Từ kinh nghiệm của Shark, chúng tôi đặt ra 4 mục tiêu cho Spark SQL:

1. **Hỗ trợ xử lý quan hệ** cả bên trong chương trình Spark (trên các RDD nguyên bản) lẫn trên các nguồn dữ liệu bên ngoài thông qua một API thân thiện với lập trình viên.
2. **Cung cấp hiệu năng vượt trội** bằng cách tận dụng các kỹ thuật DBMS đã được khẳng định.
3. **Dễ dàng hỗ trợ các nguồn dữ liệu mới**, bao gồm dữ liệu bán cấu trúc (JSON) và các cơ sở dữ liệu ngoài có thể liên kết truy vấn (*query federation*).
4. **Cho phép mở rộng** với các thuật toán phân tích nâng cao như xử lý đồ thị và học máy.

---

## 3. Giao Diện Lập Trình (Programming Interface)

Spark SQL vận hành như một thư viện chạy phía trên Spark (Hình 1). Nó cung cấp các giao diện SQL truy cập qua JDBC/ODBC hoặc dòng lệnh console, cùng với **DataFrame API** được tích hợp sâu vào các ngôn ngữ lập trình của Spark.

### 3.1. DataFrame API

Trừu tượng hóa chính trong API của Spark SQL là một **DataFrame: tập hợp phân tán các dòng dữ liệu có cùng một lược đồ chung (distributed collection of rows with the same schema)**.

* DataFrame tương đương với một bảng (**table**) trong cơ sở dữ liệu quan hệ, và cũng có thể thao tác tương tự như các tập hợp phân tán nguyên bản trong Spark (RDD).
* **Khác với RDD, DataFrame theo dõi và quản lý chặt chẽ Schema của chúng**, hỗ trợ các phép toán quan hệ cho phép tối ưu hóa thực thi tốt hơn.
* DataFrame có thể được tạo từ các bảng trong Catalog hệ thống hoặc từ các RDD chứa đối tượng Java/Python hiện có.
* Mỗi DataFrame cũng có thể được nhìn nhận như một `RDD[Row]`, cho phép người dùng quay lại gọi các API thủ tục của Spark như `.map()`.
* **Đặc tính Trì hoãn (Lazy):** Mỗi đối tượng DataFrame đại diện cho một **Kế hoạch logic (Logical Plan)** để tính toán tập dữ liệu, nhưng không có tính toán nào diễn ra cho đến khi người dùng gọi một thao tác đầu ra (như `save`, `count`, `collect`).

**Ví dụ:**

```scala
val ctx = new HiveContext()
val users = ctx.table("users")
val young = users.where(users("age") < 21)
println(young.count())
```

Trong đoạn mã này:

* `users` và `young` là các DataFrame.
* `users("age") < 21` là một biểu thức trong ngôn ngữ đặc tả (DSL) của DataFrame, được bắt lại dưới dạng **Cây cú pháp trừu tượng (Abstract Syntax Tree - AST)**, chứ không phải là một hàm Scala đóng kín như trong API RDD truyền thống.
* Khi người dùng gọi `count()`, Spark SQL xây dựng một **Kế hoạch vật lý (Physical Plan)** để tính toán kết quả cuối cùng, bao gồm các tối ưu hóa như chỉ quét đúng cột `"age"` nếu dữ liệu lưu dạng cột (Parquet), hoặc dùng chỉ mục trong nguồn dữ liệu để đếm số dòng thỏa mãn.

### 3.2. Mô Hình Dữ Liệu (Data Model)

Spark SQL sử dụng mô hình dữ liệu lồng nhau (**nested data model**) hỗ trợ tất cả các kiểu dữ liệu SQL chính:

* Kiểu nguyên tử: `boolean`, `integer`, `double`, `decimal`, `string`, `date`, `timestamp`.
* Kiểu phức hợp (không nguyên tử): `structs`, `arrays`, `maps`, và `unions`. Các kiểu phức hợp có thể lồng nhau để tạo ra các cấu trúc mạnh mẽ.
* Kiểu người dùng tự định nghĩa (**User-Defined Types - UDTs**).

### 3.3. Các Thao Tác Trên DataFrame (DataFrame Operations)

Người dùng thực hiện các thao tác quan hệ bằng một DSL tương tự như R data frame và Python Pandas:

* **Các toán tử quan hệ cơ bản:** Chiếu cột (`select`), lọc dòng (`where` / `filter`), kết nối (`join`), gom nhóm tổng hợp (`groupBy`).
* Tất cả các toán tử này đều tiếp nhận các đối tượng biểu thức (**expression objects**) trong một DSL có giới hạn, cho phép Spark **nắm bắt trọn vẹn cấu trúc của biểu thức thành một cây AST** để chuyển cho Catalyst tối ưu hóa.

**Ví dụ tính số nhân viên nữ trong từng phòng ban:**

```scala
employees
  .join(dept, employees("deptId") === dept("id"))
  .where(employees("gender") === "female")
  .groupBy(dept("id"), dept("name"))
  .agg(count("name"))
```

Ở đây:

* `employees("deptId") === dept("id")` xây dựng một cây AST biểu diễn phép so sánh bằng.
* Điều này **khác hoàn toàn với API RDD nguyên bản**, vốn tiếp nhận các hàm chứa mã Scala/Java/Python tùy ý đóng kín khiến động cơ thực thi bị "mù mờ" (*opaque to the runtime engine*).

---

## 4. Trình Tối Ưu Hóa Catalyst (Catalyst Optimizer)

Để hiện thực hóa Spark SQL, chúng tôi thiết kế một bộ tối ưu hóa có thể mở rộng mới mang tên **Catalyst**, dựa trên các cấu trúc lập trình hàm trong ngôn ngữ **Scala**.

Catalyst phục vụ hai mục đích:

1. Giúp dễ dàng bổ sung các kỹ thuật và tính năng tối ưu hóa mới cho Spark SQL (đặc biệt cho dữ liệu bán cấu trúc và phân tích nâng cao).
2. Cho phép các nhà phát triển bên ngoài mở rộng bộ tối ưu — ví dụ bổ sung các luật đẩy bộ lọc xuống hệ thống lưu trữ ngoài (như HBase), hoặc hỗ trợ các kiểu dữ liệu mới.
   Catalyst hỗ trợ cả tối ưu hóa dựa trên luật (**Rule-Based Optimization - RBO**) và tối ưu hóa dựa trên chi phí (**Cost-Based Optimization - CBO**).

Tại vùng lõi của nó, Catalyst chứa một thư viện tổng quát để **biểu diễn các Cây (Trees) và áp dụng các Luật (Rules) để thao tác trên các cây đó**.

```
[SQL Query hoặc DataFrame]
           │
           ▼
[Unresolved Logical Plan]  ──(1. Analysis + Catalog)──►  [Logical Plan]
                                                              │
                                                              ▼ (2. Logical Optimization)
                                                      [Optimized Logical Plan]
                                                              │
                                                              ▼ (3. Physical Planning + Cost Model)
                                                      [Selected Physical Plan]
                                                              │
                                                              ▼ (4. Code Generation)
                                                      [RDDs / JVM Bytecode]
```

*(Hình 3 trong bài báo: 4 giai đoạn lập kế hoạch truy vấn trong Catalyst)*

### 4.1. Cấu Trúc Cây (Trees)

Kiểu dữ liệu chính trong Catalyst là một **Cây (Tree)** được tạo thành từ các đối tượng nút (**Node objects**). Mỗi nút có một kiểu nút và không hoặc nhiều nút con. Các kiểu nút mới được định nghĩa trong Scala dưới dạng lớp con của `TreeNode`. Các đối tượng này là bất biến (**immutable**) và được thao tác thông qua các phép biến đổi hàm.

**Ví dụ một cây biểu thức đơn giản cho phép tính `x + (1 + 2)` (Hình 2):**

```scala
Add(Attribute("x"), Add(Literal(1), Literal(2)))
```

### 4.2. Các Luật Biến Đổi (Rules)

Cây được biến đổi bằng các **Luật (Rules)** — là các hàm biến một cây thành một cây khác. Cách phổ biến nhất là sử dụng một tập hợp các hàm **So khớp mẫu (Pattern Matching)** để tìm và thay thế các cây con có cấu trúc cụ thể.

Ví dụ luật thu gọn hằng số (**Constant Folding**):

```scala
tree.transform {
  case Add(Literal(c1), Literal(c2)) => Literal(c1 + c2)
  case Add(left, Literal(0))         => left
  case Add(Literal(0), right)        => right
}
```

Khi áp dụng luật này cho cây `x + (1 + 2)`, Catalyst nhận diện nhánh `Add(Literal(1), Literal(2))` khớp với mẫu hằng số và thu gọn thành `Literal(3)`, biến cây thành `x + 3`.

* **Chạy đến điểm cố định (Fixed Point):** Catalyst gom các luật thành từng nhóm (**batches**) và thực thi từng nhóm cho đến khi **cây không còn thay đổi nữa** (đạt điểm cố định). Điều này cho phép từng luật viết rất đơn giản nhưng khi chạy lặp lại sẽ mang lại hiệu quả tối ưu hóa toàn cục lớn.

### 4.3. Bốn Giai Đoạn Của Catalyst Trong Spark SQL

Catalyst sử dụng khung biến đổi cây qua **4 giai đoạn liên tiếp** (Hình 3):

#### 4.3.1. Phân Tích Cú Pháp Ngữ Nghĩa (Analysis)

Truy vấn ban đầu (từ câu lệnh SQL hoặc DataFrame) bắt đầu bằng một **Kế hoạch logic chưa phân giải (Unresolved Logical Plan)**:

* Ví dụ câu lệnh `SELECT col FROM sales`: Spark chưa biết `col` có kiểu dữ liệu gì, thậm chí không biết `col` có thực sự tồn tại trong bảng `sales` hay không.
* Catalyst sử dụng một đối tượng **Catalog** (theo dõi các bảng trong nguồn dữ liệu) cùng các luật phân tích để:
  * Tra cứu bảng trong Catalog.
  * Ánh xạ các thuộc tính có tên (`col`) vào danh sách các cột do toán tử con cung cấp.
  * Gán định danh duy nhất (Unique ID) cho các thuộc tính.
  * Lan truyền và ép kiểu dữ liệu tương thích (`type coercion`).
* Kết quả tạo ra một **Kế hoạch logic đã phân giải (Resolved Logical Plan)**.

#### 4.3.2. Tối Ưu Hóa Kế Hoạch Logic (Logical Optimization)

Giai đoạn này áp dụng các luật tối ưu hóa kinh điển của hệ quản trị cơ sở dữ liệu:

* **Đẩy bộ lọc xuống sâu nhất có thể (Predicate Pushdown):** Lọc dữ liệu ngay từ lúc đọc file thay vì nạp hết vào RAM rồi mới lọc.
* **Cắt tỉa cột chiếu (Projection / Column Pruning):** Bỏ các cột không sử dụng trong câu truy vấn để giảm băng thông I/O.
* **Thu gọn hằng số (Constant Folding):** Tính toán trước các biểu thức hằng số tại thời điểm compile.
* **Đơn giản hóa biểu thức Boolean (Boolean Expression Simplification):** Ví dụ rút gọn `NOT(a AND b)` hoặc loại bỏ các điều kiện luôn đúng/sai.

#### 4.3.3. Lập Kế Hoạch Vật Lý (Physical Planning)

Ở giai đoạn này, Spark SQL nhận Kế hoạch logic đã tối ưu và sinh ra một hoặc nhiều **Kế hoạch vật lý (Physical Plans)** sử dụng các toán tử thực thi tương thích với động cơ Spark.

* Catalyst sử dụng **Mô hình chi phí (Cost Model)** để lựa chọn kế hoạch tối ưu nhất. Ví dụ: Nếu một bảng được ước lượng là nhỏ, Catalyst sẽ tự động chọn thuật toán **Broadcast Hash Join** thay vì thuật toán Shuffle Join thông thường.
* Bộ lập kế hoạch vật lý cũng thực hiện gom các toán tử (như gộp phép chiếu và lọc vào chung một tác vụ map của Spark).
* Kế hoạch được chọn gọi là **Selected Physical Plan**.

#### 4.3.4. Sinh Mã Máy Thực Thi (Code Generation)

Giai đoạn cuối cùng là biên dịch các biểu thức và kế hoạch vật lý thành **Mã bytecode của máy ảo Java (JVM Bytecode)** để chạy trực tiếp trên từng máy tính Worker.

* Vì Spark SQL chủ yếu thao tác trên dữ liệu trong bộ nhớ RAM, nơi mà tốc độ xử lý bị nghẽn bởi CPU (**CPU-bound**), nên việc sinh mã giúp tăng tốc vượt bậc.
* Nếu không có sinh mã (mô hình thông dịch cổ điển), mỗi dòng dữ liệu sẽ phải duyệt qua cây đối tượng `Add`, `Literal`, phát sinh hàng triệu lời gọi hàm ảo (**virtual function calls**) và rẽ nhánh điều kiện làm chậm CPU.
* Catalyst sử dụng tính năng **Quasiquotes** của Scala để ghép các cây AST thành mã nguồn Scala/Java tại runtime, sau đó biên dịch trực tiếp ra bytecode. Kết quả mang lại hiệu năng tương đương với một chương trình Java được viết tay và tối ưu tỉ mỉ bởi chuyên gia.

---

## 5. Các Tính Năng Nâng Cao Trên Catalyst (Advanced Features)

Nhờ kiến trúc có khả năng mở rộng của Catalyst, nhóm tác giả đã xây dựng 3 tính năng mạnh mẽ:

1. **Tự động suy luận lược đồ cho JSON (Schema Inference for JSON):**
   Người dùng chỉ cần trỏ tới file JSON, Catalyst tự quét dữ liệu, suy luận kiểu dữ liệu của từng trường (kể cả các trường lồng nhau), tạo thành một Schema hoàn chỉnh mà không cần lập trình viên phải định nghĩa thủ công.
2. **Kiểu dữ liệu cho Học máy (Data Types for Machine Learning):**
   Bổ sung kiểu dữ liệu Vector (dày và thưa - *dense and sparse vectors*) vào thẳng hệ thống kiểu của Catalyst, cho phép các thuật toán MLlib chạy trực tiếp trên các cột của DataFrame.
3. **Liên kết truy vấn tới nguồn ngoài (Query Federation):**
   Cho phép một câu truy vấn có thể kết nối (Join) đồng thời giữa một bảng trong Hive, một file JSON trên HDFS, và một bảng quan hệ trong MySQL thông qua JDBC. Catalyst tự động đẩy các bộ lọc xuống MySQL để chỉ kéo đúng dữ liệu cần thiết về cụm Spark.

---

## 6. Đánh Giá Thực Nghiệm (Evaluation)

Bài báo đánh giá hiệu năng của Spark SQL trên cụm máy chủ phân tán (EC2 cluster) và so sánh với:

* **Shark và Apache Hive:** Spark SQL chạy nhanh hơn Shark từ **$2\times$ đến $4\times$**, và nhanh hơn Hive từ **$10\times$ đến $100\times$**.
* **Mã nguồn Spark RDD nguyên bản (Native Spark):**
  * Trong các truy vấn có thể biểu diễn bằng SQL, DataFrame API chạy nhanh hơn RDD nguyên bản lên tới **$2\times$ (trên Scala)** và lên tới **$10\times$ (trên Python)**.
  * Lý do: Với RDD trong Python, dữ liệu phải liên tục chuyển đổi qua lại giữa tiến trình Python và JVM (phát sinh chi phí serialization rất lớn). Nhưng với DataFrame, toàn bộ dữ liệu được quản lý dưới dạng nhị phân bên trong JVM, Python chỉ gửi cây lệnh AST cho Catalyst xử lý!

---

## 7. Kết Luận (Conclusion)

Spark SQL đã thu hẹp thành công khoảng cách giữa hai thế giới: **Xử lý quan hệ (Relational)** và **Lập trình thủ tục (Procedural)** trong điện toán dữ liệu lớn. Thông qua **DataFrame API**, người dùng có thể biểu diễn các truy vấn quan hệ một cách tự nhiên bên cạnh các thuật toán phức tạp. Thông qua **Catalyst Optimizer**, Spark SQL cung cấp một khung làm việc tối ưu hóa có khả năng mở rộng mạnh mẽ, hỗ trợ suy luận lược đồ, đẩy bộ lọc xuống nguồn ngoài, và sinh mã bytecode trực tiếp tại thời điểm thực thi. Spark SQL đánh dấu một bước tiến hóa quan trọng đưa Apache Spark trở thành một nền tảng xử lý dữ liệu hợp nhất và tối ưu toàn diện.
