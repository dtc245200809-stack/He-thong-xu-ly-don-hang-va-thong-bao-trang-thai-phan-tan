# Đề tài 01 - Hệ thống xử lý đơn hàng và thông báo trạng thái phân tán (C# / .NET 10)

## Kiến trúc hệ thống

```text
Client -> Order API (5001) -> RabbitMQ -> Order Worker -> RabbitMQ -> Notification Service (5002, SignalR) -> Client
              |                                |
              +---------> PostgreSQL <---------+
```

### Cấu trúc Solution (`DistributedOrderSystem.sln`)

- **`src/Shared`**: Entities (`Order`, `OrderItem`, `OrderStatus`), DTOs & Message Contracts (`CreateOrderRequest`, `OrderResponse`, `ProcessOrderMessage`, `OrderStatusChangedEvent`), `OrderDbContext` (EF Core + PostgreSQL), và `RabbitMqHelper`.
- **`src/OrderApi`**: ASP.NET Core Web API cung cấp các endpoint:
  - `POST /orders`: Tạo đơn hàng (`Pending`), lưu PostgreSQL, phát sự kiện trạng thái ban đầu và đẩy message xử lý vào queue `order.process.queue`.
  - `GET /orders`: Tra cứu danh sách đơn hàng (hỗ trợ `?status=Pending|Processing|Completed|Failed`).
  - `GET /orders/{id}`: Tra cứu chi tiết và trạng thái đơn hàng.
  - Swagger UI tại `/swagger`.
- **`src/OrderWorker`**: .NET Worker Service nhận message từ `order.process.queue`, cập nhật trạng thái `Pending -> Processing -> Completed / Failed` vào PostgreSQL và phát `OrderStatusChangedEvent` lên exchange `order.events.exchange`.
  - Quy tắc kiểm tra mẫu trong Worker: đơn hàng tự động chuyển `Failed` nếu số lượng sản phẩm `> 100` hoặc tên sản phẩm chứa `fail` / `outofstock`; các đơn hợp lệ chuyển `Completed`.
- **`src/NotificationService`**: ASP.NET Core SignalR Service lắng nghe queue `notification.order-status.queue` và đẩy thông báo thời gian thực tới client qua SignalR Hub `/hubs/orders`, kèm sẵn Web Dashboard tại `http://localhost:5002`.
- **`src/OrderClient`**: Ứng dụng Console C# kết nối SignalR Hub và gọi REST API để kiểm thử từ terminal.

---

## Cách chạy hệ thống

### Cách 1: Chạy toàn bộ bằng Docker Compose (khuyến nghị)

```bash
docker compose up --build
```

Sau khi khởi động:
- **Web Dashboard + SignalR**: http://localhost:5002
- **Order API Swagger**: http://localhost:5001/swagger
- **RabbitMQ Management UI**: http://localhost:15672 (`guest` / `guest`)

### Cách 2: Chạy bằng .NET 10 SDK trên máy local

Yêu cầu đã cài [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0) và Docker (hoặc PostgreSQL + RabbitMQ chạy local).

1. Khởi động PostgreSQL và RabbitMQ:
   ```bash
   docker compose up -d postgres rabbitmq
   ```
2. Build solution:
   ```bash
   dotnet build DistributedOrderSystem.sln
   ```
3. Chạy từng service ở các terminal riêng:
   ```bash
   dotnet run --project src/OrderApi
   dotnet run --project src/OrderWorker
   dotnet run --project src/NotificationService
   ```
4. (Tùy chọn) Chạy Console Client C#:
   ```bash
   dotnet run --project src/OrderClient
   ```

---

## Ví dụ gọi API nhanh

### Tạo đơn hàng mới (`POST /orders`)

```bash
curl -X POST http://localhost:5001/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerName": "Nguyen Van A",
    "customerEmail": "vana@example.com",
    "items": [
      { "productName": "Laptop Dell XPS", "quantity": 1, "unitPrice": 25000000 }
    ]
  }'
```

### Xem danh sách đơn hàng (`GET /orders`)

```bash
curl http://localhost:5001/orders
```

### Xem chi tiết đơn hàng (`GET /orders/{id}`)

```bash
curl http://localhost:5001/orders/<ORDER_ID>
```
