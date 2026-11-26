# PRISM (ACM SoCC 2026) — Paper Specification & Theoretical Synthesis

> **Paper Title:** Fine-Grained Data Provenance Through User-Defined Functions in Spark
> **Author:** Muhammad Ali Gulzar (Virginia Tech - SEED Lab)
> **Conference:** Proceedings of the ACM Symposium on Cloud Computing (**SoCC '26**), November 18–20, 2026, Singapore.
> **DOI:** [10.1145/3828161.3857899](https://doi.org/10.1145/3828161.3857899)
> **Repository:** [`repos/prism-spark-provenance`](../../repos/prism-spark-provenance)

---

## 1. Tóm tắt học thuật (Abstract)

Các hệ thống xử lý dữ liệu lớn như Apache Spark xử lý các tập dữ liệu khổng lồ bằng cách kết hợp các toán tử luồng dữ liệu (dataflow operators) với các hàm do người dùng định nghĩa (User-Defined Functions - UDFs) viết bằng SQL và PySpark. Khi kết quả đầu ra xuất hiện bất thường, lập trình viên phải tìm ra vùng dữ liệu đầu vào chính xác chịu trách nhiệm.

Các phương pháp truy vết nguồn gốc (Data Provenance) hiện nay (như Titian 2015) chỉ trả lời được bản ghi đầu vào nào sinh ra đầu ra, nhưng **dừng lại ngay trước ranh giới của UDF** — nơi chứa đựng phần lớn logic nghiệp vụ của luồng xử lý. Các phương pháp này chủ yếu hoạt động ở cấp độ dòng (row-level), không thể chỉ ra trường (field/cell) nào bên trong dòng thực sự gây ra lỗi, cũng như mức độ đóng góp (influence) của từng dòng vào kết quả cuối cùng.

**PRISM** giải quyết triệt để vấn đề này:

1. **Truy vết xuyên qua UDF**: Trả về chính xác các trường dữ liệu đầu vào và các bản ghi tham gia, được xếp hạng theo mức độ ảnh hưởng (Influence Ranking).
2. **Kỹ thuật viết lại cú pháp (Python AST Rewriting)**: Thay vì bọc đối tượng (Taint Wrapper) làm chậm và xung đột với thư viện C (như NumPy), Prism viết lại cây cú pháp trừu tượng của UDF để lan truyền phả hệ tự nhiên, đồng thời bóc tách rõ ràng giữa **Data Lineage** (luồng dữ liệu tính toán) và **Control Lineage** (luồng rẽ nhánh điều kiện).
3. **Thuật toán Xếp hạng Ảnh hưởng $O(n)$**: Đo lường mức độ một bản ghi làm dịch chuyển kết quả đầu ra mà không cần tính toán lại toàn bộ dữ liệu (không cần $O(n \cdot T)$ brute-force).
4. **Tích hợp Spark không xâm lấn**: Gắn kết vào Spark 4.1 thông qua `SparkSessionExtensions` và các toán tử `TapExec` cắm vào cây kế hoạch vật lý (Physical Plan) của Catalyst.

---

## 2. Các thành phần kiến trúc cốt lõi

### 2.1. Catalyst Physical Plan Tap Operators (`TapExec`)

Prism chèn các toán tử `TapExec` vào sau giai đoạn tối ưu hóa của Catalyst và trước giai đoạn Code Generation:

* **Scan Tap**: Đặt ngay tại toán tử quét tệp, gắn nhãn định danh bản ghi `(partition_id, row_offset)`.
* **UDF Tap**: Đặt trên hàm Python UDF, ghi nhận các trường dữ liệu mà UDF đã đọc.
* **Aggregate Tap**: Đặt phía map-side trước shuffle, ghi nhận ID và giá trị đóng góp của từng bản ghi vào nhóm.
* **Post Tap**: Đặt sau bước gom nhóm cuối cùng để ghi nhận group key hash đầu ra.

### 2.2. Phân tách Luồng Dữ liệu (Data) và Luồng Điều khiển (Control)

```python
# Ví dụ UDF:
def convert_temp(val, unit):
    if unit == 'C':
        return val * 1.8 + 32
    return val

# Prism AST Rewrite tự động bóc tách:
# -> 'val' thuộc về DATA LINEAGE (tham gia trực tiếp vào công thức nhân/cộng)
# -> 'unit' thuộc về CONTROL LINEAGE (chỉ tham gia vào biểu thức điều kiện rẽ nhánh)
```

### 2.3. Công thức Xếp hạng Ảnh hưởng (Influence Ranking)

Với hàm tổng hợp tuyến tính $F(X) = \sum_{i=1}^n x_i$:

$$
\text{Influence}(x_k) = F(X) - F(X \setminus \{x_k\}) = x_k
$$

Với hàm trung bình $A(X) = \frac{1}{n} \sum_{i=1}^n x_i$:

$$
\text{Influence}(x_k) = A(X) - A(X \setminus \{x_k\}) = \frac{x_k - A(X)}{n - 1}
$$

Prism tính toán trực tiếp giá trị này trong thời gian $O(1)$ cho mỗi bản ghi dựa vào summary captured tại Aggregate Tap, đạt độ phức tạp toàn cục $O(n)$ qua một lần duyệt duy nhất.
