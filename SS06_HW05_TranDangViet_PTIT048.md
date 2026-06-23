# BÀI 5: Thực hành Thiết kế Hệ thống Hướng Sự kiện và Xử lý Đơn hàng (Creative/Advanced)

## 1. Ý đồ thiết kế quy trình 3 bước

Quy trình 3 bước này mô phỏng chính xác vòng đời phát triển phần mềm và ra quyết định kiến trúc của một System Designer / Senior Engineer trong môi trường thực tế:

- **Bước 1 (Đánh giá & Lựa chọn công nghệ - Trade-offs):** Khi bắt đầu chuyển đổi sang Event-Driven Architecture, việc đầu tiên là chọn Message Broker. Việc yêu cầu AI so sánh Kafka và RabbitMQ giúp xác định rõ giới hạn, ưu nhược điểm của từng công nghệ dựa trên bài toán cụ thể (gửi email, cộng điểm, báo kho).
- **Bước 2 (Thiết kế chịu lỗi & Resilience - What-if Scenario):** Hệ thống phân tán luôn tiềm ẩn rủi ro sập dịch vụ (Network Partition/Service Crash). Giả định kịch bản sập Email Service giúp giải quyết hai vấn đề cốt lõi: Tính bền bỉ của message (Durability) và Tính lũy đẳng (Idempotency - chống trùng lặp dữ liệu) khi khôi phục. Ở đây chọn Redis là mảnh ghép hoàn hảo để giải quyết bài toán Idempotency.
- **Bước 3 (Thực thi mã nguồn chuẩn Production - Code Generation):** Sau khi đã chốt kiến trúc (Kafka) và cơ chế chịu lỗi (Redis, Retry, DLQ), bước cuối cùng là hiện thực hóa nó bằng mã nguồn. Cấu trúc Chain of Thought (CoT) bắt buộc AI phải tư duy logic về trình tự xử lý trước khi viết code, đảm bảo code sinh ra không bị thiếu sót logic nghiệp vụ (check Redis -> Gửi Email -> Catch Error/Retry -> DLQ).

---

## 2. Nội dung 3 Prompt Thiết kế

### Prompt 1: Tư vấn và lựa chọn Broker

> "Đóng vai trò là System Designer, hãy giúp hệ thống SpeedyCart thiết kế kiến trúc Event-Driven. Khi đơn hàng hoàn tất, hệ thống sinh ra event `OrderCompletedEvent` để 3 dịch vụ khác tiêu thụ: Gửi Email, Cộng điểm thành viên, Báo nhà kho đóng gói. Hãy đề xuất và so sánh chi tiết 2 giải pháp Message Broker: Apache Kafka và RabbitMQ cho bài toán này. Yêu cầu lập bảng so sánh cụ thể về: Hiệu năng (Performance), Khả năng mở rộng (Scalability) và Độ tin cậy (Reliability). Dựa vào đó, hãy đưa ra quyết định chọn Broker nào là phù hợp nhất."

### Prompt 2: Phân tích kịch bản sập hệ thống (What-if Scenario)

> "Giả sử tôi chọn Apache Kafka. Bây giờ hãy phân tích kịch bản sự cố sau: Nếu Email Service bị sập nguồn (crash) trong 3 tiếng đồng hồ, liệu các tin nhắn `OrderCompletedEvent` trên Kafka có bị mất không? Quan trọng hơn, khi Email Service được khởi động lại sau 3 tiếng, làm thế nào để đảm bảo nó chỉ tiêu thụ và gửi đúng 1 email cho mỗi đơn hàng (chống gửi trùng email - Idempotency), tránh làm phiền khách hàng? Hãy đề xuất giải pháp kỹ thuật cụ thể sử dụng Redis làm Idempotency Key Store."

### Prompt 3: Thiết kế Prompt sinh mã nguồn CoT (Code Generation with CoT)

> "Đóng vai Senior Java Developer. Hãy áp dụng phương pháp tư duy từng bước (Chain of Thought - CoT) để viết mã nguồn Java Spring Boot cho Kafka Consumer của Email Service (class `OrderEventListener`). Ràng buộc kỹ thuật:
>
> 1. Dùng `@KafkaListener` để hứng event.
> 2. Tích hợp `RedisTemplate` để kiểm tra Idempotency Key trước khi thực sự gọi đến `EmailService.send()`.
> 3. Nếu gặp lỗi kết nối với Mail Server, sử dụng cơ chế Retry của Spring Kafka để tự động thử lại.
> 4. Nếu thử lại thất bại quá 3 lần, tự động đẩy event sang Dead Letter Queue (DLQ).
> 5. Ghi log rõ ràng bằng `@Slf4j`.
>    Hãy trình bày phần suy nghĩ (CoT) của bạn trước, sau đó mới viết mã nguồn."

---

## 3. Minh chứng thực tế (Log Chat với AI)

Dưới đây là toàn bộ log chat tương tác với AI theo 3 prompt đã thiết kế.

### Lượt Chat 1: So sánh Kafka vs RabbitMQ

**[USER]**: Đóng vai trò là System Designer, hãy giúp hệ thống SpeedyCart thiết kế kiến trúc Event-Driven... (Nội dung Prompt 1)

**[AI]**: Chào bạn, với tư cách là System Designer, tôi xin trình bày phân tích kiến trúc cho hệ thống SpeedyCart với bài toán phát tán `OrderCompletedEvent` tới 3 Consumer (Email, Reward, Warehouse).

**Bảng so sánh Apache Kafka và RabbitMQ:**

| Tiêu chí                               | RabbitMQ (Smart Broker, Dumb Consumer)                                                | Apache Kafka (Dumb Broker, Smart Consumer)                                                                              |
| :------------------------------------- | :------------------------------------------------------------------------------------ | :---------------------------------------------------------------------------------------------------------------------- |
| **Mô hình cốt lõi**                    | Message Queue (AMQP), Push-based.                                                     | Distributed Commit Log, Pull-based.                                                                                     |
| **Hiệu năng (Performance)**            | Xử lý hàng chục ngàn msg/giây. Độ trễ (latency) cực thấp (microsecond).               | Xử lý hàng triệu msg/giây. Băng thông (throughput) khổng lồ.                                                            |
| **Khả năng mở rộng (Scalability)**     | Mở rộng theo cụm (cluster) nhưng cấu hình phức tạp. Nút cổ chai thường ở Broker.      | Sinh ra để phân tán. Dễ dàng scale theo partition. Rất phù hợp với hệ thống Cloud-native.                               |
| **Độ tin cậy & Lưu trữ (Reliability)** | Tin nhắn thường bị xóa ngay sau khi Consumer xác nhận (ACK). Khó xem lại tin nhắn cũ. | Lưu trữ tin nhắn xuống đĩa cứng (Persistent disk) theo thời gian cấu hình (VD: 7 ngày). Hỗ trợ Replay (phát lại) event. |
| **Routing (Định tuyến)**               | Cực kỳ mạnh mẽ với Exchange (Direct, Fanout, Topic).                                  | Định tuyến đơn giản thông qua Topic.                                                                                    |

**Quyết định lựa chọn:**
Đối với kiến trúc Event-Driven của E-commerce hiện đại, tôi **đề xuất lựa chọn Apache Kafka**.
_Lý do:_ Hệ thống của bạn sử dụng mô hình _Pub/Sub_ phân tán. `OrderCompletedEvent` cần được nhiều dịch vụ tiêu thụ độc lập với tốc độ khác nhau. Khả năng lưu trữ dữ liệu vĩnh viễn (durability) của Kafka cho phép các dịch vụ mới (ví dụ sau này bạn thêm dịch vụ _Phân tích Dữ liệu_) có thể đọc lại toàn bộ lịch sử đơn hàng từ đầu mà không làm ảnh hưởng đến các dịch vụ hiện tại.

---

### Lượt Chat 2: Kịch bản sập Email Service & Redis Idempotency

**[USER]**: Giả sử tôi chọn Apache Kafka. Bây giờ hãy phân tích kịch bản sự cố sau: Nếu Email Service bị sập nguồn... (Nội dung Prompt 2)

**[AI]**: Câu hỏi rất thực tế và chạm đến vấn đề hóc búa nhất của Distributed Systems!

**1. Message có bị mất không?**
**Không.** Khác với cơ chế in-memory của nhiều hệ thống cũ, Kafka ghi tất cả tin nhắn (events) xuống đĩa cứng (Disk) theo cấu trúc log. Các tin nhắn `OrderCompletedEvent` vẫn nằm an toàn trên Kafka Topic. Email Service (nóng vai trò là Consumer Group) sẽ tạm dừng việc ghi nhận (commit offset). Khi nó được bật lại sau 3 tiếng, nó sẽ đọc tiếp từ _offset_ cuối cùng mà nó đã đọc thành công trước khi sập. Do đó, không có đơn hàng nào bị bỏ sót.

**2. Giải quyết bài toán Idempotency (Chống trùng lặp) bằng Redis**
Khi hệ thống sập giữa chừng, rất có thể Email Service đã gửi email rồi nhưng _chưa kịp commit offset_ về Kafka thì bị mất điện. Khi bật lại, Kafka sẽ gửi lại message đó, dẫn đến khách hàng bị nhận 2 email (At-least-once delivery).

**Giải pháp với Redis Idempotency Key:**
Chúng ta sẽ sử dụng cơ chế `SETNX` (Set if Not eXists) của Redis.

- **Tạo Key duy nhất:** Dùng cấu trúc `order:email:processed:{orderId}`.
- **Quy trình khi có event:**
  1. Khi nhận event từ Kafka, Consumer gọi Redis `SETNX order:email:processed:{orderId} "PROCESSING" EX 86400` (TTL 1 ngày).
  2. Nếu lệnh trả về `1` (True): Đây là tin nhắn mới. Tiếp tục gửi Email. Gửi xong, update giá trị thành `"COMPLETED"`.
  3. Nếu lệnh trả về `0` (False): Key này đã tồn tại, tức là đơn hàng này đã được gửi email (hoặc đang gửi). Consumer lập tức bỏ qua (Skip) tin nhắn này và commit offset.

Cơ chế này dùng Redis làm "bảo vệ cổng", chặn đứng mọi tin nhắn bị duplicate do Network Retry hoặc Consumer Restart gây ra.

---

### Lượt Chat 3: Code Generation with Chain of Thought

**[USER]**: Đóng vai Senior Java Developer. Hãy áp dụng phương pháp tư duy từng bước (Chain of Thought - CoT) để viết mã nguồn Java Spring Boot... (Nội dung Prompt 3)

**[AI]**: Chào bạn, tôi là Senior Developer. Dưới đây là phân tích tư duy của tôi để giải quyết bài toán và mã nguồn thực tế.

**[Chain of Thought - Tư duy từng bước]**

1. **Tiếp nhận Event:** Tôi sẽ tạo class `OrderEventListener` và dùng `@KafkaListener` lắng nghe topic `order-completed-topic`.
2. **Kiểm tra Idempotency (Redis):** Tôi cần inject `StringRedisTemplate`. Trước khi xử lý, dùng phương thức `setIfAbsent()` (tương đương SETNX) với key chứa OrderID. Nếu trả về false, tôi ghi log và `return` ngay lập tức để né duplicate.
3. **Thực thi nghiệp vụ:** Gọi hàm `emailService.send()`.
4. **Xử lý ngoại lệ & Retry:** Spring Kafka cung cấp cơ chế `@RetryableTopic`. Tôi sẽ dùng annotation này ngay trên method để nó tự động tạo ra các topic retry (retry-0, retry-1...) và tự động backoff.
5. **Dead Letter Queue (DLQ):** Khi vượt quá số lần retry trong `@RetryableTopic` (ví dụ 3 lần), Spring Kafka sẽ tự động ném message đó vào topic DLT (Dead Letter Topic).
6. **Bảo vệ rủi ro:** Nếu gọi gửi Email bị văng Exception (Timeout, Network), tôi phải xóa key PROCESSING ở Redis đi để đợt Retry sau Kafka có thể thực hiện lại bước check Idempotency trót lọt.

**[Mã nguồn Java Spring Boot - OrderEventListener.java]**

```java
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventListener {

    private final StringRedisTemplate redisTemplate;
    private final EmailService emailService;

    private static final String IDEMPOTENCY_PREFIX = "order:email:processed:";

    /**
     * @RetryableTopic tự động cấu hình:
     * - attempts = 3: Thử tối đa 3 lần.
     * - backoff: Đợi 2 giây, sau đó nhân đôi thời gian đợi cho lần tiếp (multiplier).
     * - dltTopicSuffix = "-dlt": Nếu thử 3 lần đều fail, chuyển vào Topic Dead Letter.
     */
    @RetryableTopic(
            attempts = "3",
            backoff = @Backoff(delay = 2000, multiplier = 2.0),
            autoCreateTopics = "false",
            dltTopicSuffix = "-dlt"
    )
    @KafkaListener(topics = "order-completed-topic", groupId = "email-notification-group")
    public void handleOrderCompletedEvent(OrderCompletedEvent event,
                                          @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {

        log.info("Received event from Topic [{}]. Processing Email for Order ID: {}", topic, event.getOrderId());

        String idempotencyKey = IDEMPOTENCY_PREFIX + event.getOrderId();

        // 1. Kiểm tra Idempotency bằng Redis (SETNX)
        // Thiết lập khóa tồn tại trong 7 ngày để dọn rác tự động
        Boolean isNewMessage = redisTemplate.opsForValue()
                               .setIfAbsent(idempotencyKey, "PROCESSING", Duration.ofDays(7));

        if (Boolean.FALSE.equals(isNewMessage)) {
            // Key đã tồn tại -> Bỏ qua tin nhắn trùng lặp
            log.warn("Idempotency Check: Email for Order ID {} is already processed or processing. Skipping duplicate message.", event.getOrderId());
            return;
        }

        try {
            // 2. Thực thi nghiệp vụ gửi Email
            emailService.sendOrderConfirmation(event.getOrderId(), event.getCustomerEmail());

            // 3. Đánh dấu hoàn thành
            redisTemplate.opsForValue().set(idempotencyKey, "COMPLETED", Duration.ofDays(7));
            log.info("Successfully sent confirmation email for Order ID: {}", event.getOrderId());

        } catch (Exception e) {
            // RẤT QUAN TRỌNG: Nếu lỗi, phải xóa cờ "PROCESSING" ở Redis
            // để cơ chế Retry của Kafka lần sau gọi lại không bị chặn bởi Idempotency.
            log.error("Failed to send email for Order ID: {}. Triggering Kafka Retry mechanism...", event.getOrderId());
            redisTemplate.delete(idempotencyKey);

            // Ném Exception ra ngoài để Spring Kafka biết là lỗi và đưa vào luồng Retry
            throw new EmailProcessingException("Error connecting to Mail Server", e);
        }
    }

    // Phương thức xử lý riêng biệt khi message lọt vào DLT (Dead Letter Topic)
    @KafkaListener(topics = "order-completed-topic-dlt", groupId = "email-notification-dlt-group")
    public void processDltMessage(OrderCompletedEvent event) {
        log.error("DLT ALERT: Order ID {} has failed to send email after 3 retries. Manual intervention required!", event.getOrderId());
        // Tại đây có thể lưu message lỗi vào Database hoặc bắn cảnh báo lên Slack/Telegram cho đội vận hành.
    }
}
```
