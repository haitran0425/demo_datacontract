# Lakehouse Data Contract Platform

Nền tảng **Data Lakehouse** triển khai trọn gói trên Docker theo kiến trúc **Medallion (Bronze → Silver → Gold)** kết hợp **Data Contract chuẩn ODCS v3.2.0** xuyên suốt từ khâu phát triển (*Shift-Left CI/CD*), thực thi pipeline (*Runtime Enforcement*) cho tới quản trị, theo dõi chất lượng và cảnh báo sự cố (*Catalog, Lineage & Observability*).

---

## 1. Tổng quan dự án

Hệ thống mô phỏng luồng dữ liệu nghiệp vụ bán hàng từ **Odoo ERP (PostgreSQL)** sang **Lakehouse Apache Iceberg** lưu trữ trên cụm **MinIO (4 node, EC:2)**, phục vụ truy vấn phân tích qua **Trino HTTPS** với phân quyền tập trung bằng **Apache Ranger** và quản trị dữ liệu tập trung bằng **OpenMetadata `2.1.2`**:

- **Nguồn dữ liệu & giả lập:** Odoo ERP + PostgreSQL (`res_partner`, `product_template`, `product_product`, `sale_order`, `sale_order_line`) và dịch vụ `simulator` tạo dữ liệu giao dịch theo batch.
- **Lưu trữ & định dạng bảng:** Cụm MinIO 4 node (EC:2) sau Nginx + **Apache Iceberg** (hỗ trợ branching/WAP và time-travel).
- **Xử lý & chuyển đổi:**
  - **Bronze:** PySpark Standalone (1 Master, 2 Workers) đọc tăng dần từ PostgreSQL và ghi Iceberg.
  - **Silver & Gold:** `dbt Core` kết nối **Spark Thrift Server**, áp dụng mô hình **Iceberg WAP (`Write → Audit → Publish`)** để cô lập dữ liệu kiểm thử trước khi công bố lên nhánh `main`.
- **Điều phối:** **Apache Airflow `3.3.2`** (`LocalExecutor`), đồng thời chạy trực tiếp **OpenMetadata Managed APIs (`2.1.2.0`)** nên không cần dựng thêm cụm Airflow thứ 2.
- **Truy vấn & Bảo mật:** **Trino HTTPS** tích hợp plugin **Apache Ranger** kiểm soát truy cập theo role/zone và tự động masking cột dữ liệu nhạy cảm (PII).
- **Quản trị & Quan sát dữ liệu:** **OpenMetadata `2.1.2`** (3 container tinh gọn: PostgreSQL, OpenSearch, Server) hiển thị Data Catalog, Lineage đa tầng, Data Contract UI, kết quả kiểm thử chất lượng, Profiler và bắn cảnh báo sự cố qua **Discord**.

---

## 2. Kiến trúc áp dụng Data Contract

Dự án lấy thư mục [`contracts/`](contracts/) gồm **16 file chuẩn ODCS v3.2.0 (`*.odcs.yaml`)** trong Git làm **nguồn chuẩn duy nhất (*Single Source of Truth*)**, tự động kiểm soát dữ liệu qua **5 lớp phòng vệ** nối tiếp nhau:

```mermaid
flowchart LR
    Git["Git: contracts/**/*.odcs.yaml<br/>(ODCS v3.2.0 - Single Source of Truth)"]

    subgraph CI["Lớp 1: Shift-Left CI/CD (GitHub Actions)"]
        CLI["datacontract-cli<br/>lint & breaking check"]
        Pytest["pytest<br/>dbt Gold sync & Ranger PII check"]
    end

    subgraph Runtime["Lớp 2 - 4: Runtime Enforcement (Airflow 3.3.2)"]
        Bronze["Bronze: Spark Schema Gate<br/>(Đọc contracts/bronze/*.odcs.yaml)<br/>Lỗi -> Quarantine + exit 42"]
        Silver["Silver: dbt + Iceberg WAP<br/>(Write -> Audit -> Publish)<br/>Lỗi error -> Chặn nhánh main"]
        Gold["Gold: dbt Model Contract (enforced)<br/>+ Iceberg WAP + Airflow DeadlineAlert<br/>(Đọc SLA từ contracts/gold/)"]
        Bronze --> Silver --> Gold
    end

    subgraph Gov["Lớp 5: Governance, Security & Observability"]
        Ranger["Apache Ranger + Trino HTTPS<br/>(Tự động sync tag & policy masking PII)"]
        OM["OpenMetadata 2.1.2<br/>Catalog | Lineage | Contract UI<br/>Observability & UI Agents (Airflow 3.3.2)"]
        Discord["Discord Alerts<br/>(Pipeline, Schema Drift, SLA, Quality)"]
    end

    Git --> CLI & Pytest
    Git --> Bronze & Gold & Ranger & OM
    Gold -->|"sync_openmetadata<br/>(manifest + run_results + Profiler)"| OM
    Bronze & Gold & OM --> Discord
```

### Chi tiết 5 lớp kiểm tra Data Contract

| Lớp | Mục tiêu kiểm soát | Công cụ thực thi | Hành động khi vi phạm |
|---|---|---|---|
| **1. Git & CI/CD** (*Shift-Left*) | Cú pháp chuẩn ODCS v3.2.0, phát hiện thay đổi phá vỡ cấu trúc (*breaking changes*), kiểm tra đồng bộ cột Gold và danh sách PII | `datacontract-cli` (`lint`, `breaking`) + `pytest` trong [`.github/workflows/data-contract-ci.yml`](.github/workflows/data-contract-ci.yml) | Đỏ CI, chặn merge PR trước khi code vào `main` |
| **2. Tầng Bronze** | Schema đầu vào từ Odoo (cột bắt buộc, kiểu dữ liệu, kiểm soát schema drift) | Spark Schema Gate ([`spark/jobs/common/bronze.py`](spark/jobs/common/bronze.py)) đọc trực tiếp `contracts/bronze/*.odcs.yaml` | Chặn ghi vào Bronze, đẩy bản ghi lỗi sang `iceberg.quarantine.bronze_dead_letter`, bắn Discord và dừng job (`exit 42`) |
| **3. Tầng Silver** | Chất lượng dữ liệu (`not_null`, `unique`, logic nghiệp vụ) | `dbt test` trên nhánh Iceberg WAP cô lập `audit_<run_id>` ([`airflow/dags/task_groups/dbt_wap.py`](airflow/dags/task_groups/dbt_wap.py)) | Test mức `error` fail → chặn `Publish`, nhánh `main` giữ nguyên dữ liệu sạch cũ; test mức `warn` ghi nhận vào `run_results.json` |
| **4. Tầng Gold** | Schema cứng đầu ra + chất lượng mô hình Star Schema (SCD2, khóa ngoại) + SLA Freshness | `dbt Model Contract (enforced: true)` khớp 1-1 với `contracts/gold/*.odcs.yaml` + Iceberg WAP + Airflow `DeadlineAlert` ([`airflow/dags/odoo_hourly.py`](airflow/dags/odoo_hourly.py)) | Sai schema → dừng ngay bước `Write`; fail test → chặn `Publish`; quá hạn SLA (budget 15p / SLO 75p) → `SyncCallback` bắn alert `CRITICAL` về Discord |
| **5. Bảo mật & Quản trị** | Che dữ liệu nhạy cảm PII + hiển thị hợp đồng, Lineage, Observability & sự cố | [`scripts/init_ranger.py`](scripts/init_ranger.py) (sync PII từ ODCS sang Ranger) + **OpenMetadata `2.1.2`** ([`airflow/dags/utils/openmetadata.py`](airflow/dags/utils/openmetadata.py), [`scripts/sync_odcs_to_openmetadata.py`](scripts/sync_odcs_to_openmetadata.py), [`scripts/init_openmetadata_alerts.py`](scripts/init_openmetadata_alerts.py)) | Mask tự động cột PII qua Trino; cập nhật trạng thái hợp đồng & 70+ kết quả test lên OpenMetadata UI, bắn Discord (`/slack`) và theo dõi Incident |

### Phân vai các công cụ Data Contract chính

- **`Data Contract CLI`:** Hoạt động ở giai đoạn phát triển & CI/CD để validate cú pháp ODCS (`lint`) và ngăn chặn breaking changes (`breaking`) trước khi triển khai.
- **`Spark + dbt (Iceberg WAP) + Airflow SLA`:** Thực thi ràng buộc hợp đồng trực tiếp khi ETL chạy (chặn dữ liệu xấu ở Quarantine hoặc nhánh `audit`, giám sát độ trễ SLA).
- **`OpenMetadata 2.1.2` (tích hợp trực tiếp Airflow `3.3.2`):** Đóng vai trò trung tâm quản trị cho Data Consumer (DA/BI/Nghiệp vụ), Data Owner và Data Engineer — hiển thị **Data Catalog**, **Lineage** đa tầng, **Contract UI** (đồng bộ 1 chiều từ Git), **Observability** (nhận `manifest.json` + `run_results.json` của WAP, chạy Trino Profiler & UI Agents/Test Suites) và cảnh báo sự cố.

---

## 3. Cấu trúc thư mục chính

```text
├── contracts/                  # 16 file Data Contract chuẩn ODCS v3.2.0 (bronze, silver, gold)
├── compose/                    # Docker Compose: source (Odoo), lakehouse, spark, airflow, ranger, openmetadata
├── infrastructure/
│   ├── airflow/                # Dockerfile Airflow 3.3.2 (cài sẵn Spark client, dbt, datacontract-cli, OpenMetadata 2.1.2)
│   ├── openmetadata/           # Cấu hình ingestion (Postgres, Trino Metadata, dbt Artifacts, Trino Profiler)
│   ├── ranger/                 # Cấu hình RBAC, security zones, PII masking policies (ranger_config.json)
│   └── trino/                  # Cấu hình Trino HTTPS + Iceberg catalog + Ranger plugin
├── airflow/dags/               # DAG điều phối (odoo_hourly.py), task groups (bronze, dbt_wap), SLA alerts & sync_openmetadata
├── spark/jobs/                 # Spark Bronze ingestion & Schema Contract Gate (Quarantine)
├── dbt/                        # Models Silver & Gold (enforced Model Contracts), Iceberg WAP macros & tests
├── simulator/                  # Dịch vụ giả lập dữ liệu nghiệp vụ Odoo qua XML-RPC
├── scripts/                    # Tự động hóa setup/start/stop, sync ODCS -> OpenMetadata, init Ranger & Discord alerts
├── tests/                      # Unit tests kiểm tra ODCS, đồng bộ dbt/Ranger và cấu hình OpenMetadata (pytest)
├── docs/                       # Tài liệu cài đặt (SETUP.md), bảo mật (ranger.md), xử lý sự cố (RUNBOOK.md)
└── .github/workflows/          # GitHub Actions CI (datacontract lint/breaking + pytest)
```

---

## 4. Khởi chạy nhanh & Tài liệu chi tiết

### Tài liệu hướng dẫn
- **Cài đặt lần đầu & vận hành từng bước (1 → 9):** [docs/SETUP.md](docs/SETUP.md)
- **Cấu hình bảo mật Apache Ranger & HTTPS Trino:** [docs/ranger.md](docs/ranger.md)
- **Sổ tay xử lý sự cố pipeline (Runbook):** [docs/RUNBOOK.md](docs/RUNBOOK.md)

### Lệnh thao tác nhanh (PowerShell tại thư mục gốc repo)

```powershell
# Kiểm tra hợp đồng ODCS & bộ unit tests cục bộ
python .\scripts\sync_contracts.py --validate --check
python -m pytest -v tests/

# Khởi động / kiểm tra trạng thái / dừng toàn bộ cụm đã setup
.\scripts\setup.ps1 start
.\scripts\setup.ps1 status
.\scripts\setup.ps1 stop
```

### Các giao diện chính khi hệ thống hoạt động

| Dịch vụ | Địa chỉ | Vai trò |
|---|---|---|
| **OpenMetadata UI** | http://localhost:8585 | Data Catalog, Lineage, Data Contract UI, Observability & Agents |
| **Apache Airflow `3.3.2`** | http://localhost:8082 | Điều phối DAG ETL, SLA `DeadlineAlert` & OpenMetadata Agents |
| **Apache Ranger** | http://localhost:6080 | Quản lý RBAC, Security Zones & PII Masking |
| **Trino (HTTPS)** | https://localhost:8443 | Query engine phân tích dữ liệu Iceberg |
| **MinIO Console** | http://localhost:9001 | Quản lý Object Storage (4 node, EC:2) |
| **Spark Master / History** | http://localhost:8081 / :18080 | Giám sát cụm Spark & lịch sử job ingestion |
| **Odoo / Simulator** | http://localhost:8069 / :8090/docs | Nguồn dữ liệu ERP & API tạo batch giả lập |
