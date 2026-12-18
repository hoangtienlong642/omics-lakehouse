# omics-lakehouse

## Logistic Regression và MLflow

Chạy từ thư mục gốc repo. Tạo `.env` từ `.env.example` nếu chưa có và điền cấu hình của lakehouse. Các lệnh dbt cần Trino HTTPS đã được cấu hình, gồm chứng chỉ CA ở `infra/trino/etc/tls/trino-ca.crt` và `TRINO_PASSWORD_DBT`. Principal Trino cần đọc Bronze, Audit và ML, đồng thời có quyền dựng bảng Silver và Gold.

```bash
docker compose build mlflow tools
docker compose up -d --wait mlflow polaris
make bootstrap-ml
```

Nếu Postgres dùng volume từ trước khi thêm MLflow, tạo database bằng `docker compose exec postgres createdb -U postgres mlflow` sau khi Postgres chạy, rồi khởi động MLflow. `make bootstrap-ml` lưu thông tin kết nối của `svc_ml` vào `.env`.

Với Bronze đã nạp (`expression_long`, `clinical_long`, `ref_gene_annotation`) và `audit.ingest_audit` có các lần nạp biểu hiện gene thành công, chạy:

```bash
make ml-inputs
make experiment
make experiment-full
```

`make ml-inputs` dựng dữ liệu đầu vào `silver.expression_long` và `gold.ml_cohort`. Có thể bắt đầu từ `make experiment` nếu hai bảng này đã được dựng. Mức `fast` chạy Logistic Regression, Random Forest và baseline để so sánh. Mức `full` thêm các lượt Logistic Regression với ANOVA + L1 và seed bổ sung. `make baseline` chạy riêng baseline lớp đa số.

Mở MLflow tại `http://localhost:5050` và chọn experiment `omics-pancancer`. Dùng `run_id` để đối chiếu kết quả với sáu bảng `ml.ml_*` trong Iceberg.

Sau khi thực nghiệm tạo bảng `ml.*`, chạy `make ml-marts` để dựng các bảng Gold cho dashboard **Mô hình và gene** trên Superset.
