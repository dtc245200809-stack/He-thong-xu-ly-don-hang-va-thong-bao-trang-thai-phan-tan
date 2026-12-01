# Đề tài 01 - Hệ thống xử lý đơn hàng và thông báo trạng thái phân tán

## 1. Mô tả đề tài

Xây dựng một hệ thống xử lý đơn hàng theo kiến trúc phân tán. Người dùng có thể tạo đơn hàng và theo dõi trạng thái xử lý. Yêu cầu xử lý đơn hàng được đưa vào hàng đợi để Worker xử lý bất đồng bộ. Khi trạng thái đơn hàng thay đổi, hệ thống phát sự kiện và gửi thông báo thời gian thực đến client.

Kiến trúc tối thiểu của hệ thống:

```text
Client -> Order API -> RabbitMQ -> Order Worker -> RabbitMQ -> Notification Service -> Client
              |                        |
              +------> Database <------+
```

Các service phải chạy độc lập và giao tiếp với nhau qua các cơ chế phù hợp.

## 2. Chức năng chính

Hệ thống cần thực hiện được các chức năng sau:

1. Tạo đơn hàng mới từ client.
2. Lưu thông tin đơn hàng và trạng thái hiện tại.
3. Đưa yêu cầu xử lý đơn hàng vào RabbitMQ.
4. Worker nhận và xử lý đơn hàng bất đồng bộ.
5. Cập nhật trạng thái đơn hàng theo luồng tối thiểu:

   ```text
   Pending -> Processing -> Completed
                         -> Failed
   ```

6. Phát sự kiện khi trạng thái đơn hàng thay đổi.
7. Notification Service nhận sự kiện và gửi thông báo đến client bằng SignalR.
8. Tra cứu danh sách, chi tiết và trạng thái đơn hàng.

## 3. API tối thiểu

Hệ thống phải cung cấp tối thiểu các endpoint:

```text
POST /orders
GET  /orders
GET  /orders/{id}
```

Dữ liệu đơn hàng tối thiểu gồm khách hàng, danh sách sản phẩm, số lượng và thời điểm tạo đơn.


