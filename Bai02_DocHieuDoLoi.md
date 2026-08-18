# Bài 2: Đọc hiểu & Dò lỗi — Endpoint Stream “giả SSE”

## 1. Nguyên nhân lỗi cốt lõi khiến endpoint hoạt động như REST API đồng bộ (blocking)

Trong đoạn mã nguồn Controller ban đầu:

```java
@GetMapping("/api/v1/ai/stream")
public Flux<String> getStreamResponse(@RequestParam String message) {
    return chatModel.stream(new Prompt(message))
            .map(response -> response.getResult().getOutput().getText());
}
```

Nguyên nhân cốt lõi khiến hành vi trả dữ liệu bị **blocking (chặn)** nằm ở việc **thiếu khai báo định dạng nội dung trả về (Content-Type)** cho endpoint.

Khi một endpoint trả về `Flux<String>` nhưng không xác định rõ giao thức stream, mặc định Spring WebFlux sẽ coi đó là một phản hồi HTTP thông thường (`application/json` hoặc text cơ bản). Điều này dẫn đến việc Spring sẽ cố gắng chờ (buffer) cho đến khi toàn bộ luồng `Flux` phát ra phần tử cuối cùng (kết thúc quá trình sinh chữ kéo dài 20 giây của LLM), thu thập tất cả thành một response duy nhất và gửi trả về client đồng loạt.

Để khắc phục, chúng ta cần bổ sung tham số định dạng dữ liệu hướng sự kiện: `produces = MediaType.TEXT_EVENT_STREAM_VALUE` cho annotation `@GetMapping`, báo hiệu cho Spring biết cần duy trì kết nối mở và trả thẳng các chunk text về ngay khi xuất hiện.

---

## 2. Giải trình kỹ thuật chi tiết về cơ chế truyền dữ liệu stream Server-Sent Events (SSE) của Spring WebFlux

1. **Giao thức Server-Sent Events (SSE):**
   Là một chuẩn HTTP đơn hướng, cho phép máy chủ đẩy dữ liệu mới (push) đến trình duyệt liên tục mà client không cần rà soát (polling) gửi request lại lấy dữ liệu. Một Stream phản hồi bằng SSE sử dụng header Content-Type là `text/event-stream`.
2. **Cơ chế streaming với Flux trong Project Reactor & WebFlux:**
   Spring WebFlux chuyên trị các tác vụ bất đồng bộ (Non-blocking I/O) chạy dựa trên Project Reactor. Đối tượng trả về `Flux<T>` đóng vai trò là một Publisher theo mô hình Reactive Streams - nó không phản hồi lập tức một danh sách fix cứng, mà phát (emit) từng phần tử theo thời gian thực.

3. **Luồng hoạt động khi có `MediaType.TEXT_EVENT_STREAM_VALUE`:**
   Khi khai báo `produces = MediaType.TEXT_EVENT_STREAM_VALUE` ở phía Controller, Spring Framework hiểu rằng nó không nên lưu tạm bộ nhớ buffer tất cả các phần tử sinh ra từ `Flux`. Thay vào đó, mỗi khi `chatModel.stream()` có một token/phần tử chữ mới được phát ra, WebFlux ngay lập tức đóng gói phần chữ đó vào cú pháp SSE (`data: <chuỗi của bạn>\n\n`) và ghi (flush) trực tiếp xuống HTTP connection channel đang mở. Người dùng vì vậy sẽ nhận được chữ dần dần trên màn hình mà không gặp hiệu ứng delay (blocking).

---

## 3. Đoạn mã Java Controller hoàn chỉnh sau khi tự tay sửa

Dưới đây là mã nguồn đã được tối ưu lại. Việc check an toàn Null-Check trong `.map()` cũng là rất cần thiết vì trong kiến trúc Streaming của Spring AI, đôi lúc các Token event đầu/cuối của chunk có thể không chứa Text Content mà chỉ chứa Metadata, dễ dẫn đến lỗi văng `NullPointerException` làm đứt stream.

```java
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@RestController
public class ChatController {

    private final ChatModel chatModel;

    public ChatController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    /**
     * Endpoint stream xử lý chat bằng LLM.
     * Cờ "produces = MediaType.TEXT_EVENT_STREAM_VALUE" BẮT BUỘC phải có
     * để luồng dữ liệu truyền theo dạng Server-Sent Events (chữ xuất hiện dần).
     */
    @GetMapping(value = "/api/v1/ai/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> getStreamResponse(@RequestParam String message) {
        return chatModel.stream(new Prompt(message))
                // Xử lý null-safety để bảo vệ pipeline khỏi chunk đột tử
                // (Lưu ý: Tùy phiên bản Spring AI, getText() có thể là getContent())
                .map(response -> {
                    if (response != null && response.getResult() != null && response.getResult().getOutput() != null) {
                        String text = response.getResult().getOutput().getText();
                        return text != null ? text : "";
                    }
                    return "";
                });
    }
}
```
