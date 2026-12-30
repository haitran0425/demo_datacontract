# Hướng dẫn cài đặt & vận hành Lakehouse (PC Lab)

> Xem tổng quan kiến trúc và cách áp dụng Data Contract tại [README.md](../README.md). Khi xử lý sự cố pipeline, xem [docs/RUNBOOK.md](RUNBOOK.md).

Lab Docker: **Odoo/PostgreSQL → Spark → Iceberg/MinIO → Trino**, điều phối bằng Airflow `3.3.2` + dbt (Iceberg WAP); Ranger kiểm soát truy cập qua Trino; OpenMetadata `2.1.2` quản trị Catalog, Lineage, Data Contract & Observability.

Spark gồm 1 Master, 2 Worker và History Server. Ingestion từ Scheduler và dbt qua Spark Thrift dùng chung hai Worker; Thrift cấp phát động 0–2 executor. Cấu hình tài nguyên nằm trong `compose/spark_standalone_compose.yml`.

MinIO gồm **4 node × 1 volume, EC:2**, qua Nginx tại `http://minio:9000`. Cụm cùng một Docker host, chưa HA ở tầng host/proxy.

## Setup lần đầu — chạy lần lượt từ bước 1 đến 9

Tài liệu này là hướng dẫn thứ tự cài đặt chính. [docs/ranger.md](ranger.md) giải thích tài khoản, chứng chỉ, JDBC lookup và kiểm thử bảo mật; chỉ chuyển sang mục được chỉ định rồi quay lại đây.

Máy đã setup và còn volume dùng phần **Dừng và mở lại** ở cuối. Nếu chỉ làm trống các bảng Iceberg nhưng giữ Odoo, IAM, policy và chứng chỉ, giữ nguyên các cấu hình đó; sau khi mở hệ thống, chạy lại bước 8 rồi bước 9. Không chạy lại bootstrap IAM/policy để reset dữ liệu.

Yêu cầu: Docker Desktop ở chế độ Linux containers, Docker Compose v2 hỗ trợ `--wait` và `pull_policy: build`, PowerShell, Python 3.10+ trên máy host (cho `init_ranger.py`, `sync_odcs_to_openmetadata.py`). Mở PowerShell tại thư mục gốc repo.

### 1. Chuẩn bị .env và network

```powershell
.\scripts\setup.ps1 prepare
```

Script tạo `.env` từ `.env.example` **nếu chưa có**, tạo hai network external `odoo-datalake-v2` và `lakehouse-security` nếu thiếu. Hai network nội bộ còn lại do Compose tạo. File `.env` hiện có được giữ nguyên.

Điền các giá trị còn trống trong `.env` trước bước 2:

- MinIO: root và ba cặp credential Ingest, Transform, Trino.
- PostgreSQL: `ICEBERG_JDBC_USER=iceberg`, mật khẩu Iceberg/Airflow; nguồn mới theo Compose hiện tại dùng `ODOO_JDBC_USER=odoo`, `ODOO_JDBC_PASSWORD=odoo`. Volume cũ phải dùng mật khẩu đang tồn tại.
- Ranger: hai mật khẩu database, tài khoản reader; `RANGER_DB_PASSWORD` tối thiểu 8 ký tự, có chữ hoa, chữ thường và số.
- OpenMetadata: `OPENMETADATA_DB_PASSWORD`, `TRINO_OM_USER=openmetadata`, `TRINO_OM_PASSWORD` (khớp hash user `openmetadata` trong `password.db`); `OPENMETADATA_JWT_TOKEN` lấy từ OpenMetadata UI sau khi khởi động lần đầu.
- Trino: điền `TRINO_KEYSTORE_PASSWORD`, `TRINO_INTERNAL_SHARED_SECRET`, `TRINO_AIRFLOW_PASSWORD`, `TRINO_PLATFORM_ADMIN_PASSWORD`; các mật khẩu user phải khớp hash sẽ tạo ở bước 3.
- Airflow: hai secret khác nhau (`AIRFLOW_JWT_SECRET`, `AIRFLOW_API_SECRET`) và tài khoản UI `AIRFLOW_ADMIN_USER=admin` / `AIRFLOW_ADMIN_PASSWORD` (dùng chung cho đăng nhập UI Airflow và OpenMetadata Agents). Odoo web: điền đúng `ODOO_DATABASE`, `ODOO_WEB_USER`, `ODOO_WEB_PASSWORD` cho Simulator; `demo/demo` trong template chỉ dùng nếu tài khoản đó tồn tại. `DISCORD_WEBHOOK_URL` tùy chọn.

Sinh một giá trị ngẫu nhiên mỗi lần, dùng riêng cho `AIRFLOW_JWT_SECRET`, `AIRFLOW_API_SECRET`, `TRINO_INTERNAL_SHARED_SECRET`; mật khẩu database Airflow nên dùng dạng hex vì nằm trong connection URL:

```powershell
$secretBytes = New-Object byte[] 32
$generator = [System.Security.Cryptography.RandomNumberGenerator]::Create()
$generator.GetBytes($secretBytes)
$generator.Dispose()
[System.BitConverter]::ToString($secretBytes).Replace('-', '')
```

Các file secret không được commit. Đổi `.env` không tự đổi mật khẩu database/user đã lưu trên volume.

### 2. Tải image công khai và build image của dự án

```powershell
.\scripts\setup.ps1 pull
.\scripts\setup.ps1 build
```

`pull` tải image Odoo, PostgreSQL, Nginx, Spark, Trino, Ranger, OpenMetadata và công cụ htpasswd. `build` tạo image Simulator, MinIO, MinIO Client, Spark Thrift và image Airflow `3.3.2` (cài sẵn Spark client, dbt, `datacontract-cli`, `openmetadata-managed-apis` và `openmetadata-ingestion`); Dockerfile tải thêm base image/dependency khi cần. Lần đầu cần Internet và có thể mất nhiều thời gian.

Các lệnh tận dụng cache hiện có; không xóa image cũ. Các bước khởi động bên dưới dùng `--no-build --pull never`, nên thiếu image thì dừng báo lỗi thay vì ngầm build/pull.

### 3. Tạo file tài khoản Trino và chứng chỉ

Làm **mục 2 và 3** trong [docs/ranger.md](ranger.md): tạo bcrypt cho năm user `platform_admin`, `airflow`, `analyst`, `bi_lead`, `openmetadata`; tạo keystore, public certificate và truststore.

Trước khi đi tiếp phải có bốn file không rỗng:

```text
infrastructure/trino/password.db
infrastructure/trino/tls/trino.p12
infrastructure/trino/tls/trino.crt
infrastructure/trino/tls/ranger-trino-truststore.jks
```

Mật khẩu Trino airflow khớp `TRINO_AIRFLOW_PASSWORD`; platform_admin khớp `TRINO_PLATFORM_ADMIN_PASSWORD`. Giữ mật khẩu truststore để cấu hình lookup ở bước 8. **Máy đã có các file đang dùng thì giữ nguyên**, không tạo đè.

### 4. Bật nguồn Odoo và tạo database dùng chung

```powershell
.\scripts\setup.ps1 source
```

Mở http://localhost:8069; với nguồn mới, tạo database đúng `ODOO_DATABASE` (mặc định `odoo_db`), bật Demo Data và cài Sales. Điền tài khoản web Odoo phù hợp vào `ODOO_WEB_USER`/`ODOO_WEB_PASSWORD` nếu dùng Simulator. Nếu sửa hai biến này, chạy lại `setup.ps1 source` để áp dụng vào container.

Với Odoo đã có dữ liệu, không tạo lại database. Simulator có thể báo trạng thái degraded trước khi database Odoo được tạo; container healthy chưa chứng minh kết nối Odoo đã đúng. Xem chi tiết tại http://localhost:8090/api/health.

Tạo database `iceberg_catalog`, `airflow` và các role tương ứng:

```powershell
.\scripts\init-postgres.ps1
```

Script chỉ tạo role/database còn thiếu; không cập nhật mật khẩu role cũ. Kỳ vọng bảng kết quả gồm `airflow → airflow`, `iceberg_catalog → iceberg`.

### 5. Bật Ranger và bootstrap quyền

```powershell
.\scripts\setup.ps1 ranger
```

Script đợi trang đăng nhập Ranger sẵn sàng. Vào http://localhost:6080, kiểm tra đăng nhập `admin` bằng mật khẩu Ranger của lần khởi tạo. Trang đăng nhập mở được chưa bảo đảm bootstrap database đã thành công.

**Chỉ với Ranger mới**, áp dụng cấu hình trong `infrastructure/ranger/ranger_config.json`:

```powershell
python .\scripts\init_ranger.py --prune
```

Script đồng bộ user, service, role, security zone, policy và tag (tự động đọc danh sách cột PII từ `contracts/**/*.odcs.yaml`). `--prune` xóa policy Trino/role không nằm trong cấu hình quản lý, kể cả policy mặc định; không dùng tùy tiện trên máy đã tùy chỉnh quyền. Với máy đang có cấu hình đúng, **bỏ qua lệnh này**; xem trước thay đổi bằng `python .\scripts\init_ranger.py --dry-run` khi cần.

Tài khoản reader tải policy khác tài khoản Trino dùng JDBC lookup. Chưa Test Connection tới Trino ở bước này; Trino sẽ bật ở bước 7. Không cần import file export policy cũ.

### 6. Bật MinIO và bootstrap bucket/IAM

```powershell
.\scripts\setup.ps1 minio
```

Đợi bốn node và Nginx healthy. **Chỉ với cụm mới chưa có bucket/IAM**, chạy:

```powershell
.\scripts\init-minio.ps1
```

Script tạo bucket private `lakehouse`, ba policy và ba user từ `.env`. Kỳ vọng 4 drive online, EC:2, ba user enabled. Máy giữ volume và IAM đã đúng thì bỏ qua lệnh bootstrap.

| Credential | Thành phần dùng | Quyền object storage |
|---|---|---|
| Ingest | Scheduler/Spark ingestion | Đọc/ghi/xóa Bronze, Observability, Quarantine |
| Transform | Spark Thrift/dbt | Đọc Bronze; đọc/ghi/xóa Silver, Gold, Observability |
| Trino | Trino | Đọc Bronze, Silver, Gold, Observability, Quarantine; đọc/ghi/xóa view metadata trên `wap_silver`, `wap_gold` |

`init-minio.ps1` không xóa dữ liệu, nhưng chạy lại sẽ đồng bộ policy và secret user theo `.env`.

### 7. Bật OpenMetadata & platform, kiểm tra tiến trình

```powershell
.\scripts\setup.ps1 openmetadata
.\scripts\setup.ps1 platform
.\scripts\setup.ps1 status
```

Giữ DAG **Pause**, chưa trigger. Kỳ vọng 23 container chạy lâu dài (20 cụm core + 3 container OpenMetadata: `openmetadata-db`, `openmetadata-opensearch`, `openmetadata-server`); `airflow-init` và `spark-events-init` Exited (0) là bình thường. `--wait` chỉ kiểm tra healthcheck/trạng thái container mà Compose biết; cần kiểm tra thêm:

- OpenMetadata UI http://localhost:8585 (đăng nhập mặc định `admin@open-metadata.org` / `admin`): vào **Settings → Bots → `ingestion-bot`**, copy JWT token vào `OPENMETADATA_JWT_TOKEN` trong `.env` rồi chạy lại `.\scripts\setup.ps1 platform` để nạp vào `airflow-scheduler`.
- Spark Master http://localhost:8081: hai Worker **ALIVE**, Thrift đăng ký application.
- Log Thrift có `HiveThriftServer2 started`; log Trino có `SERVER STARTED`, không lỗi tải policy.

Khai báo một lần cho các lệnh Compose nâng cao bên dưới; mở PowerShell mới thì khai báo lại:

```powershell
$stack = @(
    '--project-directory', '.', '--env-file', '.env',
    '-f', '.\compose\lakehouse_docker_compose.yml',
    '-f', '.\compose\spark_standalone_compose.yml',
    '-f', '.\compose\airflow_compose.yml',
    '--profile', 'airflow'
)
docker compose @stack logs --tail 80 spark-thrift
docker compose @stack logs --tail 100 trino
```

<a id="airflow-login"></a>

#### Đăng nhập UI Airflow

Mở **http://localhost:8082**, dùng `AIRFLOW_ADMIN_USER` (mặc định **`admin`**) và **`AIRFLOW_ADMIN_PASSWORD`** đã khai báo trong `.env` (`airflow-init` tự ghi file mật khẩu cho `SimpleAuthManager` và OpenMetadata dùng đúng cặp tài khoản này để chạy **Add Agent / Run / Test Suites**). **`TRINO_AIRFLOW_PASSWORD` là mật khẩu user airflow trên Trino, không phải mật khẩu UI Airflow.** Hai biến `AIRFLOW_JWT_SECRET` và `AIRFLOW_API_SECRET` cũng không phải mật khẩu đăng nhập.

Đăng nhập xong, kiểm tra DAG `odoo_bronze_hourly` xuất hiện, không lỗi import và vẫn **Pause** trước bước 9. Trino UI dùng username/password **Trino** tại https://localhost:8443.

### 8. Bootstrap namespace; kiểm tra metadata lookup nếu cần

Sau khi Thrift sẵn sàng:

```powershell
.\scripts\setup.ps1 catalog
```

Kỳ vọng tám dòng `Namespace ready`: default, dbt_test, bronze, silver, gold, wap_silver, wap_gold, observability. Script không tạo bảng nghiệp vụ; DAG tạo bảng (rỗng trên `main`, ghi dữ liệu đầu vào nhánh tạm `audit_<run_id>`) ở lượt chạy đầu. **Chạy lại sau mỗi lần reset catalog** để tránh `SCHEMA_NOT_FOUND: iceberg.default`.

**Tùy chọn cho giao diện soạn policy:** cấu hình JDBC lookup theo **mục 4** của [docs/ranger.md](ranger.md): điền password Trino platform_admin và URL HTTPS kèm truststore, **Test Connection → Save**. Lookup giúp chọn catalog/schema/table/column khi viết policy, không phải điều kiện để pipeline chạy hoặc để plugin tải policy. Cấu hình lookup đã hoạt động thì giữ nguyên; bảng/cột nghiệp vụ chỉ xuất hiện sau khi pipeline tạo chúng.

### 9. Chạy lượt nạp đầu và kiểm thử

Đăng nhập [UI Airflow theo hướng dẫn ở bước 7](#airflow-login) trước khi trigger. DAG `odoo_bronze_hourly`: **Check Pending Branch → Bronze → Silver Write / OpenMetadata Audit (`audit_om`) / Publish → Gold Write / OpenMetadata Audit (`audit_om`) / Publish**. Lưu ý cần điền sẵn `OPENMETADATA_JWT_TOKEN` và chạy `python .\scripts\init_ranger.py` (để có Security Zone `WAP` cho `wap_silver`/`wap_gold`) trước khi trigger lượt đầu vì `audit_om` dùng OpenMetadata qua Trino HTTPS làm chốt chặn publish. Ingestion lọc theo `write_date`, nên Success vẫn có thể đọc 0 dòng nếu cửa sổ quá hẹp.

Tính lookback từ dữ liệu nguồn ngay trước lượt chạy:

```powershell
.\scripts\initial-load-window.ps1
```

Script chỉ đọc nguồn, không trigger DAG. Trong Airflow, tạo **một manual run mới**:

| Tham số | Giá trị |
|---|---|
| `lookback_hours_override` | Số `suggested_lookback_hours` vừa tính; không dùng cố định số của máy khác |
| Các `lookback_<tên bảng>` | Để trống để dùng giá trị chung |

Bật DAG để Scheduler xử lý. Chờ run hoàn tất, không trigger lặp lại. Bật lịch có thể tạo thêm scheduled run; các run hourly sau dùng lookback mặc định.

Sau DAG success, đồng bộ metadata bảng thật, hợp đồng ODCS v3.2.0 (kèm mô tả cột Catalog, Domain, Certification, Tier, PII tags), OpenLineage, 6 pipeline theo dõi Warning theo từng bảng và cảnh báo Discord (`/slack`) vào OpenMetadata (chạy 1 lần khi khởi tạo bảng mới; các lần chạy DAG sau `audit_om` tự đồng bộ view `wap_*` & chạy trực tiếp OpenMetadata Blocking Test Suites, còn **Metadata / Profiler / Warning DQ / Auto Classification** quản trị trực tiếp qua **OpenMetadata UI Agents**):

```powershell
docker compose @stack exec airflow-scheduler metadata ingest -c /opt/lakehouse/openmetadata/postgres_metadata.yaml
docker compose @stack exec airflow-scheduler metadata ingest -c /opt/lakehouse/openmetadata/trino_metadata.yaml
python .\scripts\sync_odcs_to_openmetadata.py
python .\scripts\init_openmetadata_openlineage.py
python .\scripts\init_openmetadata_warning_pipeline.py
python .\scripts\init_openmetadata_alerts.py
```

*(OpenLineage trên Spark Bronze và Spark Thrift tự động bắn Table & Column Lineage 4 chặng `Odoo Postgres → Bronze → Silver → Gold` về `POST /api/v1/openlineage/lineage` mỗi khi DAG chạy; tùy chọn bổ sung: chạy `dbt compile --full-refresh` vào `/opt/lakehouse/dbt-artifacts/compile/manifest.json` rồi chạy **dbt Agent** trên OpenMetadata UI nếu muốn xem thêm Compiled SQL trên tab dbt.)*

Kiểm tra kết nối Trino HTTPS từ Scheduler bằng client chuẩn:

```powershell
docker compose @stack exec -w /opt/airflow/dags airflow-scheduler python -c "from utils.trino_client import query_trino; print(query_trino('SELECT 1 AS ok'))"
```

Qua Trino/DBeaver, dùng platform_admin để kiểm tra dữ liệu và đối chiếu số dòng nguồn; số dòng Gold phụ thuộc mô hình nghiệp vụ, không cần bằng Bronze:

```sql
SELECT COUNT(*) FROM iceberg.bronze.res_partner;
SELECT COUNT(*) FROM iceberg.silver.res_partner;
SELECT COUNT(*) FROM iceberg.gold.fact_sales;
```

Kiểm thử đúng/sai mật khẩu, allow/deny, masking và audit theo **mục 5** của [docs/ranger.md](ranger.md). DAG Success cần đi kèm kiểm tra số dòng thực tế và quyền truy cập. Các DAG trong `airflow/dags/test/` bị loại bởi `.airflowignore`, không phải bước setup bắt buộc.

## Giao diện

| Dịch vụ | Địa chỉ |
|---|---|
| Odoo | http://localhost:8069 |
| Simulator / Swagger | http://localhost:8090 / http://localhost:8090/docs |
| Ranger Admin | http://localhost:6080 |
| OpenMetadata UI (Catalog, Lineage, Contract, Observability) | http://localhost:8585 |
| Trino (HTTPS) | https://localhost:8443 |
| MinIO Console | http://localhost:9001 |
| [Airflow — user admin, mật khẩu trong `.env`](#airflow-login) | http://localhost:8082 |
| Spark Master | http://localhost:8081 |
| Spark Worker 1 / 2 | http://localhost:8083 / http://localhost:8084 |
| Application ingestion, khi đang chạy | http://localhost:4040 |
| Spark History | http://localhost:18080 |

Trino dùng chứng chỉ tự ký; cấu hình client theo [docs/ranger.md](ranger.md). History lưu event log ingestion trong volume `spark-events`, chưa tự xóa log cũ. Thrift chưa publish UI/event log; endpoint dbt là `spark-thrift:10000`.

## Sau khi setup xong — Dừng và mở lại

Dừng platform, nguồn rồi Ranger, giữ image và volume:

```powershell
.\scripts\setup.ps1 stop
```

Lần sau bật Docker Desktop rồi chạy:

```powershell
.\scripts\setup.ps1 start
.\scripts\setup.ps1 status
```

`start` bật Ranger và đợi trang đăng nhập, bật nguồn, OpenMetadata rồi platform. Không pull/build, không chạy lại IAM, policy, chứng chỉ hay trigger DAG. DAG đã bật lịch có thể được Scheduler chạy tiếp khi mở hệ thống.

Muốn cập nhật image/code thì chạy lại bước pull/build cần thiết trước khi start. Không dùng `down -v`, xóa volume hoặc prune image để khởi động lại. `stack.ps1` vẫn dùng được cho thao tác riêng nguồn/platform; `setup.ps1` bổ sung thứ tự và quản lý cả Ranger và OpenMetadata.
