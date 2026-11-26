# Titian: Hỗ Trợ Truy Vết Nguồn Gốc Dữ Liệu Trong Apache Spark

## (Titian: Data Provenance Support in Spark)

&gt;  **Tác giả:** Matteo Interlandi, Kshitij Shah, Sai Deep Tetali, Muhammad Ali Gulzar, Seunghyun Yoo, Miryung Kim, Todd Millstein, Tyson Condie
&gt;  **Đơn vị:** Đại học California, Los Angeles (University of California, Los Angeles - UCLA)
&gt;  **Xuất bản tại:** *Proceedings of the VLDB Endowment (PVLDB)*, Tập 9, Số 3, 2015/2016.
&gt;  **Bản dịch học thuật:** Đầy đủ, chuẩn hóa thuật ngữ chuyên ngành đối chiếu song ngữ (Vietnamese Academic Translation with Inline English Terminology).

---

## Tóm Tắt (Abstract)

Việc gỡ lỗi logic xử lý dữ liệu (data processing logic) trong các hệ thống điện toán quy mô lớn dữ liệu tập trung (**DISC** - *Data-Intensive Scalable Computing*) là một nỗ lực đầy khó khăn và tiêu tốn nhiều thời gian. Các hệ thống DISC hiện nay cung cấp rất ít công cụ hỗ trợ gỡ lỗi chương trình, và hệ quả là các lập trình viên phải dành vô số thời gian để thu thập bằng chứng (ví dụ: từ các tệp nhật ký - log files) và thực hiện gỡ lỗi theo phương pháp thử và sai (trial and error debugging). Nhằm hỗ trợ nỗ lực này, chúng tôi xây dựng **Titian**, một thư viện cho phép thu thập nguồn gốc dữ liệu (**data provenance** — theo dõi dữ liệu xuyên suốt các phép biến đổi - transformations) trong Apache Spark.

Các nhà khoa học dữ liệu khi sử dụng phần mở rộng Titian cho Spark sẽ có khả năng nhanh chóng xác định tập dữ liệu đầu vào là nguyên nhân gốc rễ (root cause) của một lỗi tiềm ẩn hoặc một kết quả ngoại lai (outlier result). Titian được tích hợp trực tiếp vào nền tảng Spark và mang lại khả năng hỗ trợ truy vấn nguồn gốc dữ liệu ở tốc độ tương tác thời gian thực (**interactive speeds**) — nhanh hơn nhiều bậc độ lớn (*orders-of-magnitude faster*) so với các giải pháp thay thế hiện hành — trong khi chỉ gây tác động tối thiểu lên hiệu năng thực thi của tác vụ Spark; chi phí phụ trội ghi nhận được khi thu thập phả hệ dữ liệu (**data lineage**) hiếm khi vượt quá **30%** thời gian thực thi tác vụ nền tảng (baseline execution time).

---

## 1. Giới Thiệu (Introduction)

Các hệ thống điện toán quy mô lớn dữ liệu tập trung (**DISC** - *Data-Intensive Scalable Computing*), chẳng hạn như Apache Hadoop [1] và Apache Spark [3], đang được sử dụng rộng rãi để phân tích các khối lượng dữ liệu khổng lồ. Những hệ thống DISC này cung cấp một mô hình lập trình để xây dựng logic xử lý dữ liệu, vốn được biên dịch thành một **Đồ thị có hướng không chu trình** (**DAG** - *Directed Acyclic Graph*) gồm các toán tử xử lý dữ liệu song song (**data-parallel operators**). Các toán tử gốc trong DAG sẽ tiêu thụ dữ liệu từ một nguồn đầu vào (ví dụ: GFS [13] hoặc HDFS), trong khi các toán tử ở hạ nguồn (**downstream operators**) sẽ tiêu thụ các kết quả đầu ra trung gian (**intermediate outputs**) từ các toán tử tiền nhiệm trong DAG. Việc mở rộng quy mô trên các tập dữ liệu lớn được xử lý bằng cách phân vùng dữ liệu (**partitioning**) và giao các tác vụ (**tasks**) thực thi logic của toán tử trên từng phân vùng (**partition**).

Việc gỡ lỗi logic xử lý dữ liệu trong môi trường DISC có thể là một nhiệm vụ nan giải. Một mẫu hình gỡ lỗi lặp đi lặp lại thường xuyên là xác định tập con dữ liệu dẫn đến các lỗi hỏng (**failures**), sự cố sập ứng dụng (**crashes**) và các ngoại lệ (**exceptions**). Một mẫu hình mong muốn khác là gỡ lỗi thử - sai, trong đó các nhà phát triển thực thi lại có chọn lọc (**selectively replay**) một phần các bước xử lý dữ liệu của họ trên một tập con dữ liệu trung gian dẫn đến các kết quả ngoại lai hoặc sai lệch. Những nhu cầu thực tế này thúc đẩy sự cần thiết của việc thu thập nguồn gốc dữ liệu (**data provenance**, hay còn được gọi là phả hệ dữ liệu - **data lineage**) và hỗ trợ các khả năng truy vấn nguồn gốc thích hợp trong các hệ thống DISC. Cơ chế hỗ trợ này sẽ cho phép định danh chính xác dữ liệu đầu vào dẫn đến sự cố, ngoại lệ hoặc kết quả ngoại lai. Mục tiêu của chúng tôi là cung cấp cơ chế hỗ trợ nguồn gốc dữ liệu mang tính tương tác (**interactive data provenance support**) được tích hợp liền mạch với mô hình lập trình DISC và đáp ứng các kịch bản gỡ lỗi nêu trên.

Các phương pháp hiện nay hỗ trợ phả hệ dữ liệu trong hệ thống DISC (cụ thể là **RAMP** [18] và **Newt** [21]) không đáp ứng được mục tiêu của chúng tôi do các hạn chế sau:

1. Chúng sử dụng bộ lưu trữ bên ngoài (**external storage**) như hệ quản trị cơ sở dữ liệu phân mảnh (**sharded DBMS**) hoặc hệ thống tệp phân tán (ví dụ: HDFS) để lưu giữ thông tin phả hệ.
2. Các truy vấn nguồn gốc dữ liệu được hỗ trợ trong một giao diện lập trình tách biệt (**separate programming interface**).
3. Chúng cung cấp rất ít hỗ trợ cho việc xem dữ liệu trung gian hoặc thực thi lại (có thể với logic thay thế) các bước xử lý dữ liệu trên dữ liệu trung gian.

Những hạn chế này ngăn cản việc hỗ trợ các phiên làm việc gỡ lỗi có tính tương tác. Hơn nữa, chúng tôi chứng minh rằng các phương pháp này không vận hành hiệu quả ở quy mô lớn do chúng lưu trữ dữ liệu phả hệ ra hệ thống ngoài.

Trong bài báo này, chúng tôi giới thiệu **Titian**, một thư viện cho phép truy vết nguồn gốc dữ liệu có tính tương tác trong Apache Spark. Titian tích hợp trực tiếp với giao diện lập trình của Spark, vốn dựa trên trừu tượng hóa **Tập dữ liệu phân tán có khả năng phục hồi** (**RDD** - *Resilient Distributed Dataset*), định nghĩa một tập hợp các phép biến đổi (**transformations**) và hành động (**actions**) để xử lý các tập dữ liệu. Dữ liệu từ một chuỗi các phép biến đổi dẫn đến một RDD có thể được lưu trữ đệm trong bộ nhớ (**cached in memory**). Bản thân Spark duy trì phả hệ biến đổi chương trình (**program transformation lineage**) để có thể tái tạo lại các phân vùng RDD bị mất trong trường hợp xảy ra lỗi phần cứng.

Titian tăng cường trừu tượng hóa RDD bằng các năng lực truy vết nguồn gốc dữ liệu ở mức độ mịn (**fine-grained data provenance**). Từ bất kỳ RDD nào, lập trình viên Spark đều có thể lấy được một tham chiếu **LineageRDD**, mở ra chức năng truy vết dữ liệu (**data tracing**), tức là khả năng chuyển dịch ngược chiều (**backward**) hoặc xuôi chiều (**forward**) trong luồng dữ liệu của chương trình Spark. Từ một tham chiếu `LineageRDD` tương ứng với một vị trí trong quá trình thực thi chương trình, bất kỳ phép biến đổi RDD nguyên bản nào cũng có thể được gọi, trả về một RDD mới sẽ thực thi phép biến đổi đó trên tập con dữ liệu được tham chiếu bởi `LineageRDD`. Như chúng tôi sẽ chỉ ra, điều này tạo điều kiện thuận lợi cho khả năng truy vết ngược (hoặc xuôi) trong luồng dữ liệu, và từ vị trí đó thực thi một chuỗi các phép biến đổi RDD nguyên bản mới trên dữ liệu tham chiếu. Cơ chế truy vết được cung cấp bởi `LineageRDD` tích hợp chặt chẽ với các toán tử xử lý hàng loạt nội bộ (**internal batch operators**) và các cơ chế chịu lỗi (**fault-tolerance mechanisms**) của Spark. Do đó, Titian có thể được sử dụng trực tiếp trong một phiên giao diện dòng lệnh (**terminal session**) của Spark, mang lại khả năng hỗ trợ nguồn gốc dữ liệu mang tính tương tác cùng với các truy vấn tùy biến (**ad-hoc queries**) nguyên bản của Spark.

Tóm lại, Titian mang lại các đóng góp chính sau:

* Một hệ thống hỗ trợ thu thập và truy vấn phả hệ dữ liệu tích hợp sẵn trong Apache Spark.
* Thiết kế thu thập phả hệ giúp tối thiểu hóa chi phí phụ trội (**overhead**) trên chương trình Spark mục tiêu — hầu hết các thực nghiệm đều cho thấy chi phí phụ trội dưới **30%**.
* Chúng tôi chứng minh giải pháp của mình có khả năng mở rộng quy mô (**scale**) cho các tập dữ liệu lớn với chi phí thấp hơn đáng kể so với các công trình trước đây [18, 21].
* Hỗ trợ truy vấn nguồn gốc dữ liệu mang tính tương tác, mở rộng trực tiếp mô hình lập trình Spark RDD quen thuộc.
* Một đánh giá thực nghiệm toàn diện về Titian bao gồm nhiều phương án thiết kế kiến trúc thay thế cho việc thu thập và truy vết phả hệ dữ liệu.

Phần còn lại của bài báo được tổ chức như sau. Phần 2 cung cấp tổng quan ngắn gọn về Spark và thảo luận kinh nghiệm của chúng tôi khi sử dụng các thư viện nguồn gốc dữ liệu khác trên Spark. Phần 3 định nghĩa giao diện lập trình của Titian. Phần 4 mô tả mô hình thu thập nguồn gốc của Titian và cách triển khai nó. Đánh giá thực nghiệm của Titian được trình bày trong Phần 5. Các công trình liên quan được đề cập trong Phần 6. Phần 7 kết luận và định hướng các nghiên cứu tương lai trong không gian gỡ lỗi DISC.

---

## 2. Bối Cảnh Nền Tảng (Background)

Phần này cung cấp bối cảnh ngắn gọn về Apache Spark, hệ thống mà chúng tôi đã bổ sung các năng lực truy vết nguồn gốc dữ liệu (Phần 3). Chúng tôi cũng xem xét lại **RAMP** [18] và **Newt** [21], hai bộ công cụ dùng để thu thập phả hệ dữ liệu và hỗ trợ phân tích nguồn gốc dữ liệu ngoại tuyến (**offline analysis**) của các chương trình DISC. Công trình ban đầu của chúng tôi trong lĩnh vực này đã tận dụng hai bộ công cụ này để hỗ trợ nguồn gốc dữ liệu trong Spark. Trong quá trình thử nghiệm đó, chúng tôi đã gặp phải một loạt các vấn đề:

* **Khả năng mở rộng (scalability):** Lượng dữ liệu phả hệ khổng lồ phát sinh trong quá trình thu thập và truy vết.
* **Chi phí phụ trội tác vụ (job overhead):** Sự suy giảm tốc độ trên từng tác vụ do quá trình thu thập phả hệ gây ra.
* **Tính khả dụng (usability):** Cả RAMP và Newt đều chỉ cung cấp hỗ trợ hạn chế cho các truy vấn nguồn gốc dữ liệu.

RAMP và Newt hoạt động hoàn toàn bên ngoài hệ thống DISC mục tiêu, điều này làm cho chúng mang tính tổng quát hơn (nghĩa là có thể gắn kết với Hyracks [9], Hadoop [1], Spark [27], v.v.). Tuy nhiên, cách tiếp cận này ngăn cản việc xây dựng một môi trường lập trình hợp nhất, nơi cả phân tích dữ liệu lẫn truy vấn nguồn gốc dữ liệu có thể hoạt động đồng thời. Hơn nữa, các lập trình viên Spark đã quen thuộc với môi trường phát triển mang tính tương tác, và đây chính là điều chúng tôi muốn hỗ trợ.

### 2.1. Apache Spark

Spark là một hệ thống DISC cung cấp mô hình lập trình dựa trên **Tập dữ liệu phân tán có khả năng phục hồi** (**RDD** - *Resilient Distributed Datasets*) [27]. Trừu tượng hóa RDD cung cấp các phép biến đổi (**transformations**, ví dụ: `map`, `reduce`, `filter`, `groupBy`, `join`, v.v.) và các hành động (**actions**, ví dụ: `count`, `collect`) hoạt động trên các tập dữ liệu được phân vùng trên một cụm máy chủ. Một chương trình Spark điển hình thực thi một chuỗi các phép biến đổi và kết thúc bằng một hành động trả về giá trị kết quả (ví dụ: số lượng bản ghi của một RDD, một danh sách các bản ghi được thu thập từ RDD) về cho chương trình điều phối (**driver program**), từ đó có thể kích hoạt một chuỗi biến đổi RDD khác. Giao diện lập trình RDD có thể hỗ trợ các phép biến đổi phân tích dữ liệu và hành động này thông qua một giao diện dòng lệnh tương tác (**interactive terminal** / shell) đi kèm với Spark.

Các chương trình điều phối Spark (**driver programs**) chạy tại một vị trí trung tâm và thao tác trên các RDD thông qua các tham chiếu. Chương trình điều phối có thể là một người dùng thao tác qua terminal của Spark, hoặc có thể là một chương trình Scala độc lập. Trong cả hai trường hợp, các tham chiếu RDD đều thực hiện đánh giá lười (**lazily evaluate**) các phép biến đổi bằng cách trả về một tham chiếu RDD mới dành riêng cho thao tác biến đổi trên (các) RDD đầu vào mục tiêu. Các hành động (**actions**) sẽ kích hoạt quá trình tính toán thực sự của một tham chiếu RDD và toàn bộ các phép biến đổi RDD dẫn đến nó.

Về mặt nội bộ, Spark biên dịch một chuỗi các phép biến đổi RDD thành một DAG gồm các giai đoạn (**stages**), trong đó mỗi stage chứa một chuỗi con các phép biến đổi cho đến khi cần một bước xáo trộn dữ liệu (**shuffle step**, tức là dữ liệu bắt buộc phải được tái phân vùng). Bộ lập lịch Spark (**Spark scheduler**) chịu trách nhiệm thực thi từng stage theo thứ tự sắp xếp tô-pô (**topological order**), sử dụng các tác vụ (**tasks**) thực hiện công việc của stage trên từng phân vùng đầu vào. Mỗi stage được thực thi hoàn tất trước khi các stage phụ thuộc ở hạ nguồn được lập lịch (nghĩa là Spark thực thi DAG stage theo từng đợt - *batch executes*). Stage đầu ra cuối cùng sẽ đánh giá hành động đã kích hoạt quá trình thực thi. Kết quả của hành động được thu thập từ mỗi task và trả về cho driver program, nơi có thể khởi tạo một chuỗi biến đổi tiếp theo. Tiếp theo, chúng tôi minh họa mô hình lập trình Spark bằng một ví dụ mẫu xuyên suốt bài báo.

```scala
// Hình 1: Ví dụ mẫu: phân tích tệp nhật ký (Log Analysis)
lines = sc.textFile("hdfs://...")                                   // Dòng 1
errors = lines.filter(_.startsWith("ERROR"))                        // Dòng 2
codes = errors.map(_.split(" ")(1))                                // Dòng 3
pairs = codes.map(word =>  (word, 1))                                // Dòng 4
counts = pairs.reduceByKey(_ + _)                                   // Dòng 5
reports = counts.map(kv =>  (dscr(kv._1), kv._2))                    // Dòng 6
reports.collect.foreach(println)                                    // Dòng 7
```

**Ví dụ mẫu (Running Example):** Giả sử chúng ta có một tệp nhật ký lớn lưu trữ trong hệ thống tệp phân tán như HDFS. Chương trình Spark trong **Hình 1** chọn tất cả các dòng chứa lỗi, đếm số lần xuất hiện của lỗi theo từng mã lỗi (`error code`), và trả về một báo cáo chứa mô tả của từng lỗi cùng với số lượng xuất hiện của nó:

* Dòng 1 tải nội dung tệp nhật ký từ HDFS và gán RDD kết quả cho tham chiếu `lines`.
* Dòng 2 áp dụng một phép biến đổi `filter` trên `lines` và gán RDD kết quả cho tham chiếu `errors`, chỉ giữ lại các dòng bắt đầu bằng `"ERROR"`. (Ký tự dấu gạch dưới `_` chỉ đối số của closure trong Scala, ở đây là từng dòng của file log).
* Dòng 3 và 4 áp dụng phép biến đổi `map` để (1) trích xuất mã lỗi, và (2) ghép mỗi mã lỗi với giá trị 1 (tức là số đếm ban đầu).
* Dòng 5 áp dụng phép biến đổi `reduceByKey` tính tổng số đếm cho mỗi mã lỗi.
* Dòng 6 ánh xạ mã lỗi thành mô tả văn bản thông qua bảng băm `dscr` và lưu vào tham chiếu `reports`.
* Dòng 7 gọi hành động `collect`, kích hoạt việc đánh giá tham chiếu `reports` và in từng bản ghi kết quả ra màn hình driver.

```mermaid
flowchart TD
    subgraph Driver["Spark Driver Program"]
        Collect["Hành động collect() kích hoạt thực thi DAG"]
    end

    subgraph Stage1["Stage 1 (Pipelined Transformations)"]
        HDFS1[("HDFS Part 1")] -->  T1["Task 1: textFile ->  filter ->  map ->  pairs"]
        HDFS2[("HDFS Part 2")] -->  T2["Task 2: textFile ->  filter ->  map ->  pairs"]
        HDFS3[("HDFS Part 3")] -->  T3["Task 3: textFile ->  filter ->  map ->  pairs"]
    end

    subgraph Shuffle["Giai đoạn Shuffle (Xáo trộn & Tái phân vùng theo Mã Lỗi)"]
        T1 -.->  Shuf1["Partition 0 (Mã Lỗi A)"]
        T1 -.->  Shuf2["Partition 1 (Mã Lỗi B)"]
        T2 -.->  Shuf1
        T2 -.->  Shuf2
        T3 -.->  Shuf1
        T3 -.->  Shuf2
    end

    subgraph Stage2["Stage 2 (Aggregation & Final Map)"]
        Shuf1 -->  S2T1["Task 1: reduceByKey (Sum) ->  map (dscr)"]
        Shuf2 -->  S2T2["Task 2: reduceByKey (Sum) ->  map (dscr)"]
    end

    S2T1 -->  Collect
    S2T2 -->  Collect
```

*Hình 2: Minh họa kiến trúc cụm Spark thực thi tác vụ ví dụ với 3 phân vùng HDFS qua 2 Stages.*

**Hình 2** minh họa một cụm Spark thực thi ví dụ này trên tệp log nằm trên 3 phân vùng HDFS. Phía trên minh họa DAG stage do Spark xây dựng. Stage đầu tiên chứa các phép biến đổi của `lines`, `errors`, `codes`, và `pairs`. Stage thứ hai chứa (1) `counts` được tạo bởi `reduceByKey` (nhóm các bản ghi theo mã lỗi thông qua bước shuffle), và (2) phép biến đổi `map` cuối cùng tạo ra `reports`.

Hành động `collect` kích hoạt việc thực thi 2 stage này trên driver. Trong trường hợp cụ thể của Hình 2, ba task được sử dụng để thực thi Stage 1 trên các phân vùng HDFS đầu vào. Đầu ra của Stage 1 được xáo trộn (shuffled) thành hai phân vùng chứa các bản ghi được nhóm theo mã lỗi. Spark sau đó lập lịch một task trên mỗi phân vùng shuffled để thực thi `reduceByKey` (tính tổng) trong Stage 2, kết thúc bằng phép `map` và trả kết quả `collect` về cho driver.

### 2.2. Nguồn Gốc Dữ Liệu Trong Các Hệ Thống DISC (Data Provenance in DISC)

**RAMP** [18] và **Newt** [21] giải quyết bài toán hỗ trợ nguồn gốc dữ liệu trong hệ thống DISC thông qua một thư viện khái quát bên ngoài. Ví dụ, RAMP gắn các "tác nhân" (**agents**) bọc lấy các hàm `map` và `reduce` của người dùng trong Hadoop để thu thập phả hệ. Các tác nhân RAMP lưu phả hệ dữ liệu vào HDFS, nơi các công cụ như Hive [25] hay Pig [24] có thể truy vấn. Newt là một hệ thống thu thập phả hệ được thiết kế đặc thù để "phát hiện và giải quyết các lỗi tính toán". Tương tự RAMP, Newt chèn các agent vào luồng dữ liệu để bắt phả hệ và lưu trữ vào một cụm máy chủ MySQL chạy song song với hệ thống mục tiêu (ví dụ: Hadoop, Hyracks [9]). Các truy vấn nguồn gốc dữ liệu trong Newt được thực hiện bằng cách truy vấn SQL trực tiếp vào cụm MySQL này.

Truy vết xuyên suốt sự biến đổi của các bản ghi dữ liệu (**tracing through the evolution of record data**) là một truy vấn nguồn gốc dữ liệu phổ biến. Newt cũng đề cập đến cơ chế hỗ trợ thực thi lại (**replay**) chương trình trên một tập con dữ liệu đầu vào đã tạo ra một kết quả cụ thể (ví dụ: một giá trị ngoại lai hoặc kết quả sai). Rõ ràng, điều này trước tiên đòi hỏi khả năng **truy vết (trace)** về dữ liệu đầu vào dẫn đến kết quả cuối cùng. Chúng tôi sử dụng thuật ngữ **trace** để chỉ tiến trình xác định tập dữ liệu đầu vào đã sinh ra một tập bản ghi đầu ra cho trước. Trong bối cảnh Spark, điều này có nghĩa là liên kết mỗi bản ghi đầu ra của một phép biến đổi (hoặc một stage trong trường hợp Titian) với bản ghi đầu vào tương ứng. Việc truy vết sau đó được hỗ trợ bằng cách đệ quy qua các mối liên kết bản ghi đầu vào - đầu ra này đến điểm mong muốn trong luồng dữ liệu.

### 2.3. Hạn Chế Khi Cấy RAMP Và Newt Vào Spark (Newt and RAMP Instrumentation)

Nỗ lực đầu tiên của chúng tôi nhằm hỗ trợ nguồn gốc dữ liệu trong Spark là tận dụng Newt để thu thập phả hệ tại **ranh giới các stage (stage boundaries)**. Tuy nhiên, chúng tôi đã vấp phải nhiều trở ngại:

1. Để sử dụng Newt, trước tiên chúng tôi phải thiết lập và quản lý một cụm MySQL chạy song song với cụm Spark.
2. Vấn đề khả năng mở rộng: Khi kích thước phả hệ dữ liệu (các liên kết bản ghi) tăng lên, thời gian đáp ứng của tác vụ Spark tăng lên nhiều bậc độ lớn.
3. Hỗ trợ truy vết bị hạn chế: Để thực hiện một lệnh trace trong Newt, chúng tôi phải gửi các truy vấn SQL kết nối các bản ghi đầu ra với các bản ghi đầu vào trong một vòng lặp lặp đi lặp lại. Việc này phải thực hiện bên ngoài terminal tương tác của Spark, thông qua một tập lệnh Python.
4. Cuối cùng, cả Newt và RAMP đều **không lưu trữ dữ liệu thô (raw data)** được tham chiếu (vì làm như vậy sẽ cực kỳ tốn kém), khiến chúng tôi không thể xem dữ liệu trung gian dẫn đến kết quả đầu ra. Cũng vì lý do này, chúng tôi không rõ cơ chế "replay" trên dữ liệu trung gian trong Newt được hỗ trợ bằng cách nào.

Theo tài liệu của Newt, cơ chế cấy mã của chúng tôi bọc các stage của Spark bằng các agent của Newt để bắt phả hệ. Các agent này tạo ra các định danh duy nhất (**unique identifiers**) cho từng bản ghi dữ liệu và duy trì các tham chiếu liên kết định danh bản ghi đầu ra với các định danh bản ghi đầu vào liên quan. Các định danh và liên kết này tạo thành phả hệ dữ liệu mà Newt lưu vào các bảng MySQL.

| Kích thước Dataset | RAMP (so với Spark gốc) | Newt (so với Spark gốc) |
| :-------------------: | :-----------------------: | :-----------------------: |
|    **1 GB**    |           1.28X           |           1.69X           |
|    **10 GB**    |           1.60X           |          10.75X          |
|   **100 GB**   |           4.00X           |          86.00X          |
|   **500 GB**   |           2.60X           | Vô hạn (*Sập MySQL*) |

*Hình 3: Đánh giá định lượng thời gian thực thi tác vụ WordCount khi bắt phả hệ bằng Newt và RAMP.*

**Hình 3** đưa ra đánh giá định lượng về thời gian phụ trội cần thiết để thực thi tác vụ WordCount khi bắt phả hệ bằng Newt. Kết quả cũng bao gồm một phiên bản thiết kế theo RAMP do chúng tôi tự dựng lại trên hạ tầng Titian. Trong thực nghiệm này, chỉ có RAMP hoàn thành công việc ở mọi kích thước dữ liệu với chi phí chấp nhận được (trung bình 2.3X thời gian của Spark gốc). Ngược lại, chi phí phụ trội của Newt cực kỳ tồi tệ (chậm hơn tới 86 lần so với Spark gốc) và hoàn toàn tê liệt ở mức 500GB. Đơn giản là MySQL không thể chịu nổi thông lượng ghi phả hệ dữ liệu khổng lồ phát sinh từ tác vụ này.

---

## 3. Nguồn Gốc Dữ Liệu Trong Spark (Data Provenance in Spark)

Titian là một thư viện hỗ trợ nguồn gốc dữ liệu trong Spark thông qua giao diện lập trình ứng dụng **LineageRDD** đơn giản, mở rộng trừu tượng hóa RDD quen thuộc với các khả năng truy vết. Phần này mô tả các phần mở rộng do `LineageRDD` cung cấp cùng một số truy vấn nguồn gốc mẫu kết hợp các phần mở rộng đó với các phép biến đổi RDD nguyên bản (ví dụ: `filter`). Do thiết kế của chúng tôi tích hợp trực tiếp vào mô hình lập trình và runtime của Spark, các tiện ích mở rộng của Titian có thể được sử dụng trong các phiên tương tác Spark cho mục đích khám phá dữ liệu.

Titian mở rộng giao diện Spark RDD nguyên bản bằng phương thức `getLineage()`, trả về một đối tượng `LineageRDD` đại diện cho điểm bắt đầu của quá trình truy vết. Từ đó, `LineageRDD` cung cấp các phương thức để dịch chuyển xuyên qua luồng dữ liệu biến đổi tại các ranh giới stage:

```scala
// Hình 4: Các phương thức của LineageRDD để duyệt qua phả hệ dữ liệu
abstract class LineageRDD[T] extends RDD[T] {
    // Truy vết ngược toàn bộ về dữ liệu gốc ban đầu
    def goBackAll(): LineageRDD
  
    // Truy vết xuôi toàn bộ đến kết quả đầu ra cuối cùng
    def goNextAll(): LineageRDD
  
    // Dịch chuyển ngược một bước (về stage liền trước)
    def goBack(): LineageRDD
  
    // Dịch chuyển xuôi một bước (đến stage liền sau)
    def goNext(): LineageRDD
  
    @Override
    /* Nội soi luồng dữ liệu Spark để thu thập phả hệ */
    def compute(split: Partition, context: TaskContext): Iterator[T]
}
```

**Hình 4** liệt kê các phép biến đổi mà `LineageRDD` hỗ trợ. Các phương thức `goBackAll()` và `goNextAll()` được dùng để tính toán toàn bộ đường truy vết ngược và xuôi:

* Với một số bản ghi kết quả cho trước, `goBackAll()` trả về **tất cả các bản ghi đầu vào ban đầu** đã đóng góp tạo nên các bản ghi kết quả đó xuyên suốt chuỗi biến đổi.
* `goNextAll()` nhận vào các bản ghi đầu vào và trả về **tất cả các bản ghi kết quả cuối cùng** mà các bản ghi đầu vào đó đã góp phần tạo ra.
* Các bước dịch chuyển đơn lẻ từng bước được hỗ trợ bởi `goBack()` và `goNext()`.

Các phương thức truy vết này hoạt động tương tự như một phép biến đổi RDD nguyên bản: chúng trả về một `LineageRDD` mới tương ứng với điểm được truy vết mà **chưa thực sự đánh giá phép truy vết** (ngữ nghĩa đánh giá lười - *lazy evaluation*). Quá trình truy vết thực tế chỉ diễn ra khi một hành động RDD nguyên bản của Spark (như `count` hoặc `collect`) được gọi. Phương thức `compute` kế thừa từ lớp RDD nguyên bản được ghi đè để nội soi luồng dữ liệu của stage nhằm thu thập phả hệ.

Do `LineageRDD` kế thừa giao diện RDD nguyên bản của Spark, nó cũng bao gồm toàn bộ các phép biến đổi nguyên bản. Gọi một phép biến đổi nguyên bản trên một `LineageRDD` sẽ trả về một RDD nguyên bản mới tham chiếu đến dữ liệu thô tại điểm được truy vết cùng với phép biến đổi mong muốn sẽ xử lý dữ liệu đó. Chế độ hoạt động này tạo thành nền tảng cho cơ chế **thực thi lại (replay)** của chúng tôi. Người dùng có thể truy vết ngược từ một RDD cho trước về một điểm trung gian, sau đó tận dụng các phép biến đổi RDD nguyên bản để tái xử lý tập dữ liệu được tham chiếu.

### Ví dụ 1: Truy vết ngược (Backward Tracing)

Titian được kích hoạt bằng cách bọc `SparkContext` nguyên bản (`sc` ở dòng 1 Hình 1) bằng một `LineageContext`. Đoạn mã trong **Hình 5** lấy kết quả từ ví dụ mẫu Hình 1, chọn lỗi xuất hiện thường xuyên nhất (thông qua các thao tác `sortBy` và `take`), sau đó truy vết ngược về các dòng log đầu vào chứa lỗi đó và in chúng ra:

```scala
// Hình 5: Tìm các dòng log đầu vào chứa mã lỗi phổ biến nhất
val frequentPair = reports.sortBy(_._2, false).take(1)
val frequent = reports.filter(_ == frequentPair)
val lineage = frequent.getLineage()
val input = lineage.goBackAll()
input.collect().foreach(println)
```

### Ví dụ 2: Truy vết xuôi (Forward Tracing)

Giả sử chúng ta quan tâm đến các mã lỗi bắt nguồn từ hệ thống mạng con, được đánh dấu trong log bằng nhãn `"NETWORK"`. Đoạn mã trong **Hình 6** lọc các dòng liên quan đến mạng, lấy phả hệ và truy vết xuôi để xem các mã lỗi và số lần xuất hiện tương ứng ở đầu ra cuối cùng:

```scala
// Hình 6: Xem các mã lỗi và số đếm đầu ra chịu ảnh hưởng bởi log mạng
val network = lines.filter(_.contains("NETWORK"))
val lineage = network.getLineage()
val output = lineage.goNextAll()
output.collect().foreach(println)
```

### Ví dụ 3: Thực thi lại có chọn lọc (Selective Replay)

Giả sử sau khi tính toán số lượng lỗi, chúng ta truy vết ngược và nhận thấy rằng rất nhiều lỗi được sinh ra bởi người dùng `"Guest"`. Chúng ta muốn xem phân phối lỗi sẽ ra sao nếu **loại bỏ các lỗi do "Guest" gây ra**. Điều này được thực hiện bằng cách truy vết ngược về đầu vào, lọc bỏ `"Guest"`, sau đó tái thực thi phép tính như trong **Hình 7**:

```scala
// Hình 7: Tái tính toán phân phối lỗi mà không có người dùng "Guest"
val lineage = reports.getLineage()
val inputLines = lineage.goBackAll()
val noGuest = inputLines.filter(!_.contains("Guest"))
val newCodes = noGuest.map(_.split(" ")(1))
val newPairs = newCodes.map(word =>  (word, 1))
val newCounts = newPairs.reduceByKey(_ + _)
val newRep = newCounts.map(kv =>  (dscr(kv._1), kv._2))
newRep.collect().foreach(println)
```

Điều này khả thi vì các phép biến đổi RDD nguyên bản có thể được gọi trực tiếp từ một `LineageRDD`. Để hỗ trợ điều này, Titian tự động truy xuất dữ liệu thô được tham chiếu bởi phả hệ và áp dụng các phép biến đổi nguyên bản lên đó.

---

## 4. Thư Viện Nội Bộ Titian (Titian Internal Library)

Phần này mô tả các tác nhân (**agents**) được sử dụng để nội soi các phép biến đổi Spark RDD nhằm thu thập và lưu trữ phả hệ dữ liệu, đồng thời thảo luận cách chúng tôi tận dụng các phép biến đổi RDD nguyên bản để hỗ trợ việc truy vết thông qua giao diện `LineageRDD`.

### 4.1. Tổng Quan (Overview)

Tương tự các phương pháp tiếp cận khác [18, 21, 23], Titian sử dụng các agent để nội soi DAG stage của Spark nhằm thu thập phả hệ. Trách nhiệm chính của các agent này là:

1. Tạo ra các định danh duy nhất (**unique identifiers**) cho mỗi bản ghi mới.
2. Liên kết các bản ghi đầu ra của một thao tác cho trước (stage, bước shuffle) với các bản ghi đầu vào liên quan.

Về mặt logic, Titian tạo ra các bản ghi mới tại ba vị trí:

1. **Input (Đầu vào):** Dữ liệu được nạp từ một nguồn bên ngoài, ví dụ: HDFS, Java Collection, v.v.
2. **Stage (Giai đoạn):** Kết quả đầu ra của một stage được thực thi bởi một task.
3. **Aggregate (Gom cụm):** Trong một phép toán tổng hợp, ví dụ: combiner, group-by, reduce, và join.

Một stage của Spark xử lý một bản ghi đầu vào tại một thời điểm (pipelined) và sinh ra 0 hoặc nhiều bản ghi đầu ra. Các liên kết giữa bản ghi đầu vào và đầu ra được lưu trữ trong một bảng nằm ngay trên tầng lưu trữ cục bộ của Spark (**BlockManager**). Lược đồ của bảng này định nghĩa 2 cột: (1) định danh bản ghi đầu vào, và (2) định danh bản ghi đầu ra. Quá trình truy vết diễn ra bằng cách **thực hiện đệ quy các phép kết nối (recursive joins)** giữa các bảng này.

*Lưu ý:* Titian thu thập phả hệ tại các ranh giới stage, nhưng điều này không ngăn cản việc truy vết đến một phép biến đổi RDD cụ thể nằm bên trong stage. Tính năng này có thể được hỗ trợ bằng cách truy vết ngược về đầu vào của stage và chạy lại các phép biến đổi của stage trên dữ liệu trung gian cho đến phép biến đổi RDD cần quan tâm.

| Điểm Thu Thập (**Capture Point**) | Tác Nhân (**LineageRDD Agent**) |
| :----------------------------------------- | :------------------------------------------------------ |
| **Input** | `HadoopLineageRDDParallelLineageRDD` |
| **Stage** | `StageLineageRDD` |
| **Aggregate** | `ReducerLineageRDDJoinLineageRDD``CombinerLineageRDD` |

*Bảng 1: Các điểm thu thập phả hệ và các tác nhân tương ứng trong Titian.*

### 4.2. Các Tác Nhân Thu Thập (Capturing Agents)

Titian cấy các agent vào luồng dữ liệu của Spark tại **driver**. Khi chương trình chính gặp một action, Spark biên dịch chuỗi biến đổi thành một DAG gồm các stage. `LineageContext` can thiệp vào bước này và bổ sung các agent thu thập vào DAG stage trước khi nó được gửi tới bộ lập lịch tác vụ (**task scheduler**) để thực thi.

**Bảng 1** liệt kê các agent được sử dụng tại từng điểm thu thập:

* **HadoopLineageRDD:** Gán định danh cho các bản ghi đọc từ HDFS dựa trên phân vùng HDFS và vị trí dòng (line offset) bên trong phân vùng.
* **ParallelLineageRDD:** Gán định danh cho các bản ghi từ Java Collections (ví dụ: `ArrayList`).
* **StageLineageRDD:** Bắt luồng dữ liệu tại đầu ra của một stage không có combiner. Với mỗi bản ghi đầu ra, nó tạo một ID và liên kết ID đó với duy nhất một ID bản ghi đầu vào.
* **CombinerLineageRDD:** Xử lý thao tác kết hợp sơ bộ (combiner). Nó tạo một ID cho bản ghi đã kết hợp và liên kết ID đó với toàn bộ ID của các bản ghi đầu vào đã được gộp lại.
* **ReducerLineageRDD & JoinLineageRDD:** Can thiệp vào bước shuffle của các thao tác `reduce`, `groupBy`, và `join`. `ReducerLineageRDD` liên kết ID bản ghi đầu ra với tất cả các ID bản ghi đầu vào tạo thành nhóm tổng hợp. `JoinLineageRDD` liên kết ID bản ghi kết quả của phép join với ID bản ghi từ cả 2 phía đầu vào của phép join.

### 4.3. Cơ Chế Thu Thập Phả Hệ (Lineage Capturing)

Quá trình thu thập phả hệ bắt đầu từ phương thức `compute` của agent, được ghi đè từ lớp `RDD` của Spark.

**Lan truyền định danh từ đầu vào đến đầu ra:**
Có hai cấu hình lan truyền ID:

1. **Bên trong một stage đơn lẻ:** Titian tận dụng đặc điểm là các bản ghi trong một stage được truyền dạng ống dẫn (**pipelined**) tuần tự qua các phép biến đổi. Trước khi gửi một bản ghi vào chuỗi biến đổi của stage, agent tại đầu vào của stage lưu ID bản ghi đầu vào vào `TaskContext`. Agent tại đầu ra của stage sẽ lấy ID từ `TaskContext` để liên kết với các ID bản ghi đầu ra mà nó tạo ra.
2. **Giữa các stage liên tiếp (qua bước Shuffle):** Titian đính kèm (**piggybacks**) ID bản ghi vào từng bản ghi được gửi qua mạng (shuffled record). Ở phía bên kia của bước shuffle, ID được đính kèm này sẽ được gom nhóm cùng với các ID bản ghi khác có cùng khóa. Nhóm này được gán một ID mới và liên kết với toàn bộ các ID trong nhóm.

> **Chi tiết hiện thực Iterator của các Agent:**
>
> * **`HadoopLineageRDD`:** Gán ID gồm `(partition, offset)`, lưu ID vào `TaskContext` trước khi trả bản ghi thô cho caller.
> * **`StageLineageRDD`:** Gọi iterator cha, gán ID mới cho bản ghi đầu ra, liên kết với ID đầu vào lưu trong `TaskContext`.
> * **`CombinerLineageRDD` & `ReducerLineageRDD`:** Là các thao tác chặn (blocking), rút cạn iterator đầu vào vào một bảng băm. Agent xây dựng bảng băm nội bộ ánh xạ khóa với danh sách ID đầu vào, sau đó liên kết ID đầu ra với danh sách này.
> * **`JoinLineageRDD`:** Hoạt động tương tự nhưng trên 2 iterator đầu vào, ánh xạ khóa join với các ID bản ghi từ cả 2 phía.

### 4.4. Cơ Chế Lưu Trữ Phả Hệ (Lineage Storage)

Titian lưu trữ toàn bộ phả hệ dữ liệu trong **BlockManager** — tầng lưu trữ dữ liệu trung gian nội bộ của Spark. Các liên kết phả hệ được lưu trong một bảng của `BlockManager` cục bộ trên chính executor đang chạy agent. Các agent tích lũy các liên kết trong một vùng đệm cục bộ (**local buffer**) và đẩy (**flush**) xuống `BlockManager` theo đợt khi kết thúc thao tác.

Chúng tôi nén thông tin phả hệ (định danh và liên kết) thành định dạng lồng nhau (**nested format**), tận dụng các cấu trúc dữ liệu tối ưu hóa bộ nhớ như **RoaringBitmaps** [10] khi có thể. Nếu kích thước phả hệ vượt quá dung lượng RAM khả dụng, Titian sẽ đẩy phả hệ tràn xuống đĩa (**spill to disk**) thông qua cơ chế nguyên bản của `BlockManager`. Để giảm thiểu chi phí trễ khi ghi đĩa, Titian thực hiện flush các vùng đệm trung gian theo cơ chế **bất đồng bộ (asynchronously)**. Nhờ vậy, ngay cả khi dữ liệu phả hệ bị tràn xuống đĩa (xảy ra với tập dữ liệu &gt; 100GB trong bài toán WordCount), hiệu năng cũng hầu như không bị suy giảm.

Ngoài ra, người dùng cũng có thể xuất phả hệ ra bộ lưu trữ ngoài (như HDFS) để phục vụ phân tích hậu kỳ (**post-mortem analysis**).

### 4.5. Truy Vấn Dữ Liệu Phả Hệ (Querying the Lineage Data)

Về mặt logic, việc truy vết được thực hiện bằng cách **thực hiện đệ quy các phép kết nối (recursively joining)** giữa các bảng liên kết phả hệ lưu trong `BlockManager`.

```text
Luồng dữ liệu thô:
[HDFS Log Offset: 233, ERROR 4] ──>  [Combiner: (4, 2)] ──>  [Reducer: (4, 1344)] ──>  [Output: (Failure, 1344)]
         ▲                                   ▲                       ▲                        ▲
         │                                   │                       │                        │
Bảng Phả Hệ (Lineage Tables):                │                       │                        │
┌─────────────────┐                 ┌────────────────┐      ┌────────────────┐       ┌────────────────┐
│ HadoopLineageRDD│                 │CombinerLineage │      │ ReducerLineage │       │  StageLineage  │
├────────┬────────┤                 ├────────┬───────┤      ├────────┬───────┤       ├────────┬───────┤
│ Input  │ Output │                 │ Input  │ Output│      │ Input  │ Output│       │ Input  │ Output│
├────────┼────────┤                 ├────────┼───────┤      ├────────┼───────┤       ├────────┼───────┤
│  233   │   a    │ ◄───(Join 3)────│   a    │ (0, 4)│◄─(J2)│ (0, 4) │   4   │◄──(J1)│   4    │   0   │
│  240   │   b    │                 │   c    │ (0, 4)│      │ (1, 4) │   4   │       │  400   │   1   │
│  300   │   c    │                 │   d    │ (1, 4)│      │(0, 400)│  400  │       │  ...   │  ...  │
└────────┴────────┘                 └────────┴───────┘      └────────┴───────┘       └────────────────┘
                                                                                              ▲
                                                                 Bắt đầu truy vết từ "Failure" ──┘
```

*Hình 9: Kế hoạch truy vết logic đệ quy nối các bảng phả hệ từ kết quả "Failure" về dòng log đầu vào.*

**Hình 9** minh họa kế hoạch truy vết logic: Người dùng muốn truy vết lỗi `"Failure"` (`code = 4`). Phép `goBackAll()` đệ quy nối các bảng phả hệ từ phải qua trái qua 3 phép Join để tìm ra chính xác các offset dòng log ban đầu (offset 233, 240, 300).

```mermaid
flowchart TD
    subgraph NodeC["Node C (Executor)"]
        R_C["StageLineage: (Failure, ID: 0)"]
        Red_C["ReducerLineage: (Key: 4)"]
        R_C -->|Thao tác 1: Local Join| Red_C
        Red_C -->|Thao tác 2: Shuffle định tuyến theo partition ID| ShufRoute{"Phân phối ID (0, 4) và (1, 4)"}
    end

    subgraph NodeA["Node A (Chứa Partition 0)"]
        Comb_A["CombinerLineage (Part 0)"]
        Had_A["HadoopLineage (Part 0)"]
        ShufRoute -->|ID (0, 4)| Comb_A
        Comb_A -->|Thao tác 3: Local Join| Had_A
        Had_A -->|Thao tác 4: Local Scan| OutA["HDFS Lines: Offset 233, 240"]
    end

    subgraph NodeB["Node B (Chứa Partition 1)"]
        Comb_B["CombinerLineage (Part 1)"]
        Had_B["HadoopLineage (Part 1)"]
        ShufRoute -->|ID (1, 4)| Comb_B
        Comb_B -->|Thao tác 3: Local Join| Had_B
        Had_B -->|Thao tác 4: Local Scan| OutB["HDFS Lines: Offset 330"]
    end
```

*Hình 11: Kế hoạch truy vết phân tán được tối ưu hóa: định tuyến trực tiếp dựa vào Partition ID tránh shuffle toàn bộ.*

**Tối ưu hóa phép Join phân tán (Distributed Join Optimization):**
Nếu dùng phép Join mặc định của Spark, Spark sẽ shuffle toàn bộ bảng phả hệ của cả Combiner và Reducer trên toàn mạng. Titian tối ưu hóa điều này bằng cách nhúng **Partition ID** trực tiếp vào định danh bản ghi liên-stage (ví dụ: `(0, 4)` nghĩa là mã lỗi 4 thuộc phân vùng 0 nằm trên Node A). Như trong **Hình 11**, thông tin phân vùng này cho phép hệ thống **định tuyến trực tiếp (route)** phả hệ về đúng node lưu trữ phân vùng đó. Sau bước định tuyến, toàn bộ các phép join còn lại đều là **local join** trên từng node. Cải tiến này giúp tốc độ truy vết tăng lên **hơn 1 bậc độ lớn** so với chiến lược nối ngây thơ (**naïve join**).

### 4.6. Làm Việc Với Dữ Liệu Thô (Working with the Raw Data)

Một `LineageRDD` tham chiếu đến một tập con các bản ghi được sinh ra bởi một phép biến đổi RDD. Khi một phép biến đổi RDD nguyên bản được gọi từ một tham chiếu `LineageRDD`, Titian trả về một RDD nguyên bản sẽ áp dụng phép biến đổi đó trực tiếp lên **dữ liệu thô (raw data)** được tham chiếu bởi `LineageRDD`.

Chúng tôi tối ưu hóa việc quét phân vùng HDFS bằng một `HadoopRDD` đặc biệt có khả năng **nhảy trực tiếp đến các vị trí offset (seek offset)** do phả hệ dữ liệu cung cấp, thay vì phải quét tuần tự toàn bộ tệp HDFS từ đầu đến cuối.

### 4.7. Thảo Luận Mở Rộng (Discussion)

* **Khả năng chịu lỗi (Fault-tolerance):** Titian hoàn toàn trong suốt đối với bộ lập lịch của Spark và không phá vỡ mô hình chịu lỗi của Spark. Dữ liệu phả hệ chỉ được lưu bền vững khi một task đã hoàn thành thành công. Nếu một task bị lỗi giữa chừng, không có phả hệ rác nào được lưu lại. Trong pha truy vết, `LineageRDD` hành xử như một RDD thông thường và do đó có khả năng tự phục hồi khi có node bị sập.
* **Các phương án thiết kế kiến trúc đối chứng:**
  1. **Titian-D (Distributed - Mặc định):** Phả hệ được lưu phân tán tại `BlockManager` cục bộ của node sinh ra nó. Phù hợp nhất cho dữ liệu lớn.
  2. **Titian-P (Propagation):** Giống mô hình của Arthur [12] và IG [24], các agent không lưu phả hệ tại chỗ mà đính kèm danh sách phả hệ vào bản ghi và đẩy dần xuống hạ nguồn. Chỉ agent cuối cùng mới lưu phả hệ hoàn chỉnh dưới dạng danh sách lồng nhau (**nested list**). Truy vết nhanh như duyệt danh sách nhưng chi phí truyền mạng cực lớn khi dữ liệu lớn.
  3. **Titian-C (Centralized):** Toàn bộ phả hệ được gửi qua kênh bất đồng bộ về một máy chủ trung tâm (**lineage master**) lưu trên hệ thống tệp cục bộ. Bị nghẽn cổ chai nghiêm trọng ở quy mô lớn.

---

## 5. Đánh Giá Thực Nghiệm (Experimental Evaluation)

Thực nghiệm đo lường hai yếu tố cốt lõi:

1. **Chi phí phụ trội (Capture Overhead):** Thời gian thực thi tăng thêm của tác vụ Spark do việc bắt phả hệ gây ra.
2. **Thời gian đáp ứng của truy vấn truy vết (Tracing Latency).**

### 5.1. Thiết Lập Thực Nghiệm (General Settings)

* **Cụm máy tính:** 16 máy chủ (CPU Intel Core i7-4770 3.40GHz, 4 cores / 8 threads, 32GB RAM, 1TB đĩa). Hệ điều hành Ubuntu 12.04 64-bit.
* **Phần mềm:** Spark phiên bản 1.2.1, HDFS 1.0.4 (hệ số nhân bản replication factor = 3), MySQL 5.5.41 (cho Newt). Mỗi core chạy 2 task (tối đa 120 task đồng thời).
* **Bộ dữ liệu:**
  * Phân phối Zipf với từ điển 8.000 từ, kích thước từ **500MB đến 500GB** cho bài toán `grep` và `word count`.
  * Bộ dữ liệu PigMix Latency Queries (L1 đến L11), kích thước từ **1GB đến 1TB**. Chúng tôi chọn ra 3 truy vấn đại diện cho kịch bản xấu nhất: **L2** (Join), **L6** (Aggregate), và **L7** (Nested Plans).

### 5.2. Chi Phí Thu Thập Phả Hệ (Lineage Capture Overheads)

|     Dataset     | Titian-D (Grep) | Titian-D (WC) | RAMP (Grep) | RAMP (WC) | Newt (Grep) |
| :--------------: | :-------------: | :-----------: | :---------: | :-------: | :---------: |
| **500 MB** |      1.27X      |     1.18X     |    1.40X    |   1.34X   |    1.58X    |
|  **5 GB**  |      1.18X      |     1.14X     |    1.18X    |   1.32X   |    1.99X    |
| **50 GB** |      1.14X      |     1.22X     |    1.18X    |   3.20X   |    8.00X    |
| **500 GB** |      1.10X      |     1.29X     |    1.18X    |   2.60X   |   15.00X   |

*Bảng 2: Tóm tắt chi phí thời gian chạy của Titian-D, RAMP và Newt cho tác vụ Grep và WordCount.*

**Phân tích kết quả:**

* Với `grep` (toán tử hẹp): Titian-D và RAMP có overhead rất thấp (&lt; 1.35X). Newt bị chậm tới 15X do nút thắt cổ chai khi ghi vào MySQL. Titian-C không thể hoàn thành với dữ liệu &gt; 20GB.
* Với `word count` (toán tử rộng, có shuffle): Titian-D đạt hiệu năng xuất sắc nhất: **luôn dưới 1.3X với dữ liệu &lt; 100GB**, và **không quá 1.67X ở mức 500GB**. RAMP bị chậm từ 2X đến 3.2X do phải đẩy toàn bộ phả hệ ra đĩa HDFS. Newt hoàn toàn sụp đổ ở dữ liệu &gt; 80GB.
* **Chi phí không gian (Space Overhead):** Kích thước phả hệ thường nằm trong khoảng **30% dung lượng tập dữ liệu đầu vào**. Ngay cả khi phả hệ vượt quá RAM và bị tràn xuống đĩa (xảy ra ở mức &gt; 100GB), nhờ cơ chế flush bất đồng bộ, tốc độ xử lý vẫn không bị suy giảm đáng kể.
* **Các truy vấn PigMix:** Titian-D duy trì chi phí phụ trội **dưới 1.26X** trong mọi trường hợp (L2, L6, L7) từ 1GB đến 1TB. RAMP không thể hoàn thành tác vụ L2 ở mức 1TB, còn Newt thất bại hoàn toàn ở mức 100GB và 1TB.

### 5.3. Hiệu Năng Truy Vết (Tracing Performance)

* **Lợi ích của tối ưu hóa Join:** Kế hoạch nối tối ưu hóa của Titian (Hình 15) nhanh hơn kế hoạch ngây thơ (**naïve join**) **1 bậc độ lớn (gấp 10 lần)** ở mức 80GB. Ở mức 200GB, kế hoạch ngây thơ mất 15 phút, trong khi Titian tối ưu chỉ mất **5 giây**. Với dữ liệu trên 200GB, kế hoạch ngây thơ bị lỗi Out-Of-Memory.
* **Thời gian truy vết Grep và WordCount:**
  * `grep`: Titian-D truy vết một bản ghi tăng tuyến tính từ **0.07 giây** (ở 500MB) lên **1.5 giây** (ở 500GB) — đạt tốc độ tức thì trong phiên tương tác. Newt không đánh chỉ mục mất hơn 10 phút.
  * `word count`: Titian-D truy vết một bản ghi mất **0.08 giây** ở 1GB và **không quá 18 giây** ở 500GB. Newt có index mất hơn 1 giờ chỉ để xây dựng chỉ mục cho dữ liệu &gt; 5GB.
* **Thời gian truy vết PigMix:**
  * Với L2 (Join): Titian hoàn thành truy vết trong vài trăm mili-giây ở dữ liệu nhỏ và chỉ mất **2.1 giây** ở mức 1TB.
  * Với L6 và L7 (Aggregate): Do phải thực hiện giải nén phả hệ lồng nhau (**un-nesting / dereferencing**), thời gian truy vết ở mức 1TB tốn **25 giây** (L7) đến **55 giây** (L6) trên Titian-D. Dù vậy, nó vẫn nhanh hơn hàng chục lần so với Newt và Titian-P.

### 5.4. Hiển Thị Dữ Liệu Thô (Show me the Data)

Thao tác truy xuất dữ liệu thô trung gian từ định danh phả hệ chỉ mất từ **vài mili-giây đến vài giây** (dưới 10 giây ở mức dữ liệu hàng trăm GB). Điều này chứng minh tính khả thi vượt trội của Titian trong việc hỗ trợ các phiên làm việc gỡ lỗi tương tác và thực thi lại có chọn lọc (**selective replay**).

---

## 6. Các Công Trình Liên Quan (Related Work)

Nghiên cứu về nguồn gốc dữ liệu bắt nguồn từ cộng đồng cơ sở dữ liệu [11, 14, 20] và quy trình khoa học (**scientific workflows**) [6, 8, 17, 22]. Perm [14] hỗ trợ phả hệ quan hệ thông qua viết lại truy vấn SQL. Trong các hệ thống quy trình khoa học, phả hệ thường được theo dõi ở cấp độ thô (tệp hoặc tiến trình).

Trong lĩnh vực DISC:

* **RAMP** [18] và **Newt** [21] là các hệ thống tiên phong nhưng sử dụng lưu trữ ngoài (HDFS, MySQL) và giao diện riêng, làm mất tính tương tác và không thể mở rộng ở khối lượng dữ liệu lớn.
* **Inspector Gadget (IG)** [23] cõng thẻ định danh qua luồng dữ liệu Pig, tương tự thiết kế Titian-P nhưng chi phí truyền thông lớn.
* **Arthur** [12] chọn cách tiếp cận tái tính toán lại một phần khi có yêu cầu (on-demand re-execution). Cách này có overhead bằng 0 khi chạy, nhưng thời gian truy vết rất lâu, không thể đáp ứng tốc độ tương tác.
* **Lineage-driven fault injection (LDFI)** [4] sử dụng phả hệ để chủ động mô phỏng lỗi phần cứng kiểm tra tính chịu lỗi của hệ thống phân tán.

---

## 7. Kết Luận Và Hướng Phát Triển (Conclusion and Future Work)

Chúng tôi đã giới thiệu **Titian**, một thư viện tích hợp trực tiếp vào Apache Spark để hỗ trợ truy vết nguồn gốc dữ liệu ở cấp độ mịn với tốc độ tương tác thời gian thực. Bằng cách can thiệp vào các ranh giới stage và giai đoạn shuffle của Spark, đồng thời lưu trữ phả hệ dữ liệu dưới dạng nén ngay trong `BlockManager`, Titian chỉ gây ra chi phí phụ trội dưới 30% trong hầu hết các tác vụ thực tế, trong khi cho phép truy vết ngược xuôi và tái thực thi có chọn lọc chỉ trong vài giây.

Trong tương lai, chúng tôi dự định tích hợp sâu hơn nữa Titian với các thư viện bậc cao của Spark, chẳng hạn như **GraphX** (xử lý đồ thị) [15], **MLlib** (học máy) [2], và **Spark SQL** (xử lý truy vấn quan hệ) [7]. Chúng tôi hình dung mỗi thư viện bậc cao sẽ mở ra các chiến lược tối ưu hóa đặc thù và các yêu cầu định danh phả hệ mới.

---

## Tài Liệu Tham Khảo (References)

* [1] Apache Hadoop. `http://hadoop.apache.org`
* [2] Apache Spark MLlib. `http://spark.apache.org/mllib`
* [3] Apache Spark. `http://spark.apache.org`
* [4] P. Alvaro, J. Rosen, and J. M. Hellerstein. Lineage-driven fault injection. In *SIGMOD*, pages 331–346, 2015.
* [5] Y. Amsterdamer, S. B. Davidson, D. Deutch, et al. Putting lipstick on pig: Enabling database-style workflow provenance. *VLDB*, 5(4):346–357, 2011.
* [6] M. K. Anand, S. Bowers, and B. Ludäscher. Techniques for efficiently querying scientific workflow provenance graphs. In *EDBT*, pages 287–298, 2010.
* [7] M. Armbrust, R. S. Xin, C. Lian, et al. Spark SQL: Relational data processing in Spark. In *SIGMOD*, pages 1383–1394, 2015.
* [8] O. Biton, S. Cohen-Boulakia, S. B. Davidson, and C. S. Hara. Querying and managing provenance through user views in scientific workflows. In *ICDE*, pages 1072–1081, 2008.
* [9] V. Borkar, M. Carey, R. Grover, et al. Hyracks: A flexible and extensible foundation for data-intensive computing. In *ICDE*, pages 1151–1162, 2011.
* [10] S. Chambi, D. Lemire, O. Kaser, and R. Godin. Better bitmap performance with Roaring bitmaps. *ArXiv e-prints*, 2014.
* [11] Y. Cui and J. Widom. Lineage tracing for general data warehouse transformations. *VLDBJ*, 12(1):41–58, 2003.
* [12] A. Dave, M. Zaharia, S. Shenker, and I. Stoica. Arthur: Rich post-facto debugging for production analytics applications, 2013.
* [13] S. Ghemawat, H. Gobioff, and S.-T. Leung. The Google file system. In *SOSP*, pages 29–43, 2003.
* [14] B. Glavic and G. Alonso. Perm: Processing provenance and data on the same data model through query rewriting. In *ICDE*, pages 174–185, 2009.
* [15] J. E. Gonzalez, R. S. Xin, A. Dave, et al. GraphX: Graph processing in a distributed dataflow framework. In *OSDI*, pages 599–613, 2014.
* [16] M. A. Gulzar, M. Interlandi, S. Yoo, S. D. Tetali, T. Condie, T. Millstein, and M. Kim. BigDebug: Debugging primitives for interactive big data processing in Spark. Under Submission (ICSE 2016).
* [17] T. Heinis and G. Alonso. Efficient lineage tracking for scientific workflows. In *SIGMOD*, pages 1007–1018, 2008.
* [18] R. Ikeda, H. Park, and J. Widom. Provenance for generalized map and reduce workflows. In *CIDR*, pages 273–283, 2011.
* [19] M. Interlandi and N. Tang. Proof positive and negative in data cleaning. In *ICDE*, pages 18–29, 2015.
* [20] G. Karvounarakis, Z. G. Ives, and V. Tannen. Querying data provenance. In *SIGMOD*, pages 951–962, 2010.
* [21] D. Logothetis, S. De, and K. Yocum. Scalable lineage capture for debugging DISC analytics. In *SoCC*, pages 17:1–17:15, 2013.
* [22] P. Missier, K. Belhajjame, J. Zhao, et al. Data lineage model for taverna workflows with lightweight annotation requirements. In *IPAW*, pages 17–30, 2008.
* [23] C. Olston and B. Reed. Inspector Gadget: A framework for custom monitoring and debugging of distributed dataflows. *PVLDB*, 4(12):1237–1248, 2011.
* [24] C. Olston, B. Reed, U. Srivastava, et al. Pig Latin: A not-so-foreign language for data processing. In *SIGMOD*, pages 1099–1110. ACM, 2008.
* [25] A. Thusoo, J. S. Sarma, N. Jain, et al. Hive: A warehousing solution over a map-reduce framework. *VLDB*, 2(2):1626–1629, Aug 2009.
* [26] L. Wang, J. Zhan, C. Luo, et al. BigDataBench: A big data benchmark suite from internet services. In *HPCA*, pages 488–499, 2014.
* [27] M. Zaharia, M. Chowdhury, T. Das, et al. Resilient Distributed Datasets: A fault-tolerant abstraction for in-memory cluster computing. In *NSDI*, 2012.
* [28] W. Zhou, Q. Fei, A. Narayan, et al. Secure network provenance. In *SOSP*, pages 295–310, 2011.
* [29] W. Zhou, M. Sherr, T. Tao, et al. Efficient querying and maintenance of network provenance at internet-scale. In *SIGMOD*, pages 615–626, 2010.
