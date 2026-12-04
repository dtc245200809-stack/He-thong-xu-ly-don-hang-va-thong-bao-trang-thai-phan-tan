# Đề tài 01 - Hệ thống xử lý đơn hàng và thông báo trạng thái phân tán (C# / .NET 10)

## Kiến trúc hệ thống

```text
Client -> Order API (5001) -> RabbitMQ -> Order Worker -> RabbitMQ -> Notification Service (5002, SignalR) -> Client
              |                                |
              +---------> PostgreSQL <---------+
```

### Cấu trúc Solution (`DistributedOrderSystem.sln`)

- **`src/Shared`**: Entities (`Order`, `OrderItem`, `OrderStatus`), DTOs & Message Contracts (`CreateOrderRequest`, `OrderResponse`, `ProcessOrderMessage`, `OrderStatusChangedEvent`), `OrderDbContext` (EF Core + PostgreSQL), và `RabbitMqHelper`.
- **`src/OrderApi`** (`http://localhost:5001`): ASP.NET Core Web API hỗ trợ Correlation ID (`X-Correlation-ID`), Idempotency (`Idempotency-Key`), Rate Limiting, Transactional Outbox (`OutboxRelayService`), và các endpoint:
  - `POST /orders`: Tạo đơn hàng (`Pending`), lưu PostgreSQL + `OrderStatusHistory` + `OutboxMessages`, phát sự kiện trạng thái ban đầu và đẩy message xử lý vào `order.process.queue`.
  - `POST /orders/batch`: Tạo hàng loạt tối đa 50 đơn để kiểm thử tải & Competing Consumers.
  - `GET /orders`: Tra cứu danh sách đơn hàng (hỗ trợ lọc `?status=`, `?customer=`, sắp xếp `?sort=newest|oldest|amount_desc`, phân trang `?page=&pageSize=`).
  - `GET /orders/{id}`: Tra cứu chi tiết, thông tin worker, thời gian xử lý và lịch sử chuyển trạng thái (`StatusHistory`).
  - `POST /orders/{id}/cancel` & `POST /orders/{id}/retry`: Hủy đơn `Pending` hoặc gửi xử lý lại đơn `Failed`/`Cancelled`.
  - `GET /orders/metrics`: Thống kê tổng quan, doanh thu, tỉ lệ thành công, độ trễ xử lý trung bình và sản lượng từng Worker.
  - `GET /products` & `POST /products/{id}/restock`: Xem danh mục sản phẩm và nhập kho thực tế.
  - `GET /dlq`, `POST /dlq/simulate`, `POST /dlq/replay`: Kiểm tra, giả lập poison message và replay từ Dead-Letter Queue (`order.process.dlq`).
  - `GET /health` & Swagger UI tại `http://localhost:5001/swagger`.
- **`src/OrderWorker`**: .NET Worker Service nhận message bất đồng bộ từ `order.process.queue`, claim đơn hàng bằng atomic SQL để hỗ trợ chạy nhiều worker song song (Competing Consumers), kiểm tra & trừ tồn kho thực tế trong `products` (có Saga hoàn kho khi thanh toán mô phỏng thất bại), ghi `OrderStatusHistory` và đẩy poison/exhausted message sang `order.process.dlq`.
  - Quy tắc kiểm tra mẫu trong Worker: đơn hàng tự động chuyển `Failed` nếu số lượng sản phẩm `> 100`, tên sản phẩm chứa `fail` / `outofstock` / `hết hàng`, hoặc vượt tồn kho danh mục `products`; các đơn hợp lệ chuyển `Completed`.
- **`src/NotificationService`** (`http://localhost:5002`): ASP.NET Core SignalR Service lắng nghe queue `notification.order-status.queue` và đẩy thông báo thời gian thực tới client qua SignalR Hub `/hubs/orders`, kèm sẵn Web Dashboard tại `http://localhost:5002` và `GET /health`.
- **`src/OrderClient`**: Ứng dụng Console C# kết nối SignalR Hub và gọi REST API để kiểm thử trực tiếp từ terminal.

---

## Yêu cầu môi trường trên Windows

- **Windows 10 / 11** (Windows PowerShell 5.1 hoặc PowerShell 7+ đều tương thích).
- **[.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0)** (cần khi chạy chế độ Local / Console Client).
- **[Docker Desktop for Windows](https://www.docker.com/products/docker-desktop/)** (khuyến nghị, hỗ trợ cả chế độ chạy Docker toàn bộ lẫn chỉ chạy PostgreSQL + RabbitMQ cho chế độ Local).
  - *Tùy chọn*: Nếu không dùng Docker, bạn có thể cài PostgreSQL (port `5432`, database `order_system`, user/pass `postgres`/`postgres`) và RabbitMQ (port `5672`, user/pass `guest`/`guest`) trực tiếp trên Windows.

---

## Cách chạy hệ thống trên Windows

### Cách 1: Khởi chạy nhanh bằng script Windows (Khuyến nghị)

#### Nhấn đúp chuột (`run-windows.bat`)
Chỉ cần nhấn đúp vào file **`run-windows.bat`** ở thư mục gốc dự án. Script sẽ tự động:
1. Kiểm tra `.NET 10 SDK`.
2. Khởi động `postgres` và `rabbitmq` bằng Docker Compose (nếu Docker Desktop đang chạy) và chờ đến khi đạt trạng thái `healthy` — hoặc tự nhận diện PostgreSQL/RabbitMQ chạy local.
3. Build `DistributedOrderSystem.sln`.
4. Mở 3 cửa sổ độc lập cho `OrderApi`, `OrderWorker`, và `NotificationService`.
5. Chờ các endpoint `/health` sẵn sàng và mở Web Dashboard tại `http://localhost:5002`.

#### Chạy từ PowerShell (`run-windows.ps1`)

```powershell
# Chế độ Local (mặc định): chạy Postgres & RabbitMQ bằng Docker + 3 service .NET local
.\run-windows.ps1

# Chế độ Local, mở 2 OrderWorker song song để demo Competing Consumers
.\run-windows.ps1 -WorkerCount 2

# Chế độ Local, không tự mở trình duyệt, mở kèm Console Client
.\run-windows.ps1 -Mode Local -NoBrowser -WithClient

# Chế độ Docker: build & chạy toàn bộ hệ thống (có thể scale thêm worker)
.\run-windows.ps1 -Mode Docker
docker compose up --build --scale order-worker=2

# Nếu PowerShell báo lỗi ExecutionPolicy:
powershell -ExecutionPolicy Bypass -File .\run-windows.ps1
```

#### Dừng hệ thống (`stop-windows.ps1`)

```powershell
# Dừng các service .NET đang chạy local (giữ nguyên PostgreSQL & RabbitMQ)
.\stop-windows.ps1

# Dừng cả service local lẫn toàn bộ container Docker Compose
.\stop-windows.ps1 -StopInfra
```

---

### Cách 2: Chạy toàn bộ bằng Docker Compose

Mở **PowerShell** hoặc **Windows Terminal** tại thư mục dự án và chạy:

```powershell
docker compose up --build
```

Để dừng và dọn dẹp container:

```powershell
docker compose down
```

---

### Cách 3: Chạy thủ công từng service bằng .NET 10 SDK

1. Khởi động hạ tầng PostgreSQL và RabbitMQ:
   ```powershell
   docker compose up -d postgres rabbitmq
   ```
2. Build toàn bộ solution:
   ```powershell
   dotnet build DistributedOrderSystem.sln
   ```
3. Mở 3 cửa sổ PowerShell riêng và chạy từng service:
   ```powershell
   # Cửa sổ 1 - Order API (http://localhost:5001)
   dotnet run --project src\OrderApi --no-build

   # Cửa sổ 2 - Order Worker
   dotnet run --project src\OrderWorker --no-build

   # Cửa sổ 3 - Notification Service + Web Dashboard (http://localhost:5002)
   dotnet run --project src\NotificationService --no-build
   ```

---

## Các địa chỉ truy cập sau khi khởi động

| Thành phần | URL | Ghi chú |
| --- | --- | --- |
| **Web Dashboard + SignalR** | `http://localhost:5002` | Tạo đơn, xem danh sách, nhận thông báo realtime |
| **Order API (Swagger UI)** | `http://localhost:5001/swagger` | Tài liệu & thử trực tiếp REST API |
| **Order API Health** | `http://localhost:5001/health` | Kiểm tra trạng thái OrderApi |
| **Notification Health** | `http://localhost:5002/health` | Kiểm tra trạng thái NotificationService |
| **RabbitMQ Management UI** | `http://localhost:15672` | Đăng nhập: `guest` / `guest` |

---

## Kiểm thử hệ thống trên Windows

### 1. Kiểm thử qua Web Dashboard (SignalR Realtime)
1. Mở `http://localhost:5002` trên trình duyệt.
2. Kiểm tra chỉ báo kết nối SignalR ở góc trên đang báo đã kết nối.
3. Tạo một đơn hàng hợp lệ (ví dụ: `Laptop Dell XPS`, số lượng `1`) và quan sát trạng thái tự động cập nhật realtime: **`Pending` -> `Processing` -> `Completed`**.
4. Tạo một đơn hàng lỗi (số lượng `> 100` hoặc tên sản phẩm chứa `fail` / `outofstock`) và quan sát chuyển sang **`Failed`** kèm lý do.

### 2. Kiểm thử qua Console Client C# (`OrderClient`)

```powershell
dotnet run --project src\OrderClient
```

Có thể tùy chỉnh địa chỉ API / SignalR Hub bằng tham số dòng lệnh hoặc biến môi trường:

```powershell
# Dùng tham số CLI
dotnet run --project src\OrderClient -- --api http://localhost:5001 --hub http://localhost:5002/hubs/orders

# Hoặc dùng biến môi trường
$env:ORDER_API_URL = "http://localhost:5001"
$env:NOTIFICATION_HUB_URL = "http://localhost:5002/hubs/orders"
dotnet run --project src\OrderClient
```

### 3. Kiểm thử nhanh REST API bằng PowerShell (`Invoke-RestMethod`)

#### Tạo đơn hàng mới (`POST /orders`)

```powershell
$body = @{
    customerName  = "Nguyễn Văn A"
    customerEmail = "vana@example.com"
    items         = @(
        @{
            productName = "Laptop Dell XPS"
            quantity    = 1
            unitPrice   = 25000000
        }
    )
} | ConvertTo-Json -Depth 4

$order = Invoke-RestMethod -Uri "http://localhost:5001/orders" `
    -Method Post `
    -ContentType "application/json; charset=utf-8" `
    -Body ([System.Text.Encoding]::UTF8.GetBytes($body))

$order
```

#### Xem danh sách đơn hàng (`GET /orders`)

```powershell
# Tất cả đơn hàng
Invoke-RestMethod -Uri "http://localhost:5001/orders"

# Lọc theo trạng thái (Pending | Processing | Completed | Failed) hoặc khách hàng
Invoke-RestMethod -Uri "http://localhost:5001/orders?status=Completed"
Invoke-RestMethod -Uri "http://localhost:5001/orders?customer=Nguyen"
```

#### Xem chi tiết đơn hàng (`GET /orders/{id}`)

```powershell
Invoke-RestMethod -Uri "http://localhost:5001/orders/$($order.id)"
```

#### Hoặc dùng `curl.exe` trên Windows

```powershell
curl.exe -s http://localhost:5001/health
curl.exe -s http://localhost:5001/orders
```

---

## Xử lý sự cố thường gặp trên Windows

- **PowerShell chặn chạy file `.ps1` (`running scripts is disabled`)**:
  Dùng `run-windows.bat` hoặc chạy:
  ```powershell
  powershell -ExecutionPolicy Bypass -File .\run-windows.ps1
  ```
- **Docker Engine chưa chạy**:
  Mở **Docker Desktop**, chờ biểu tượng Docker báo **Engine running**, sau đó chạy lại `run-windows.bat` hoặc `.\run-windows.ps1`.
- **Cổng `5001` hoặc `5002` đang bị chiếm**:
  Chạy `.\stop-windows.ps1` để tắt các tiến trình cũ, hoặc kiểm tra tiến trình giữ cổng bằng:
  ```powershell
  Get-NetTCPConnection -LocalPort 5001, 5002 -State Listen -ErrorAction SilentlyContinue
  ```
- **Lỗi font tiếng Việt trong Command Prompt / PowerShell cũ**:
  Chạy `chcp 65001` hoặc sử dụng **Windows Terminal** với font hỗ trợ Unicode (như Cascadia Code / Consolas).
