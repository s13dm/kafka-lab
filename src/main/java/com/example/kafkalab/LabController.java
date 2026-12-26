package com.example.kafkalab;

import com.example.kafkalab.basic.BasicProducer;
import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.order.Order;
import com.example.kafkalab.config.Topics;
import com.example.kafkalab.order.OrderProducer;
import com.example.kafkalab.tx.TransferService;
import org.springframework.kafka.core.KafkaTemplate;
import com.example.kafkalab.admin.AdminService;
import java.util.List;
import java.util.Map;
import org.springframework.web.bind.annotation.*;

/** 실습용 REST API. curl 로 메시지를 보내고 /api/events 로 결과를 확인 */
@RestController
@RequestMapping("/api")
public class LabController {
    private final BasicProducer basic;
    private final OrderProducer orders;
    private final TransferService transfers;
    private final KafkaTemplate<String, Object> template;
    private final AdminService admin;
    private final EventLog log;

    public LabController(AdminService admin, BasicProducer basic, OrderProducer orders, TransferService transfers,
                         KafkaTemplate<String, Object> template, EventLog log) {
        this.basic = basic;
        this.orders = orders;
        this.transfers = transfers;
        this.template = template;
        this.admin = admin;
        this.log = log;
    }

    /** POST /api/basic?key=k1&message=hello */
    @PostMapping("/basic")
    public Map<String, String> basic(@RequestParam(defaultValue = "") String key,
                                     @RequestParam String message) {
        basic.send(key.isEmpty() ? null : key, message);
        return Map.of("status", "sent");
    }

    /** POST /api/orders  body: {"orderId":"o1","customerId":"c1","amount":1000} */
    @PostMapping("/orders")
    public Map<String, String> order(@RequestBody Order order) {
        orders.send(order);
        return Map.of("status", "sent");
    }

    /** STEP 5. POST /api/tx?id=t1&fail=true  (fail=true 면 중간에 예외 → 롤백) */
    @PostMapping("/tx")
    public Map<String, String> tx(@RequestParam String id, @RequestParam(defaultValue = "false") boolean fail) {
        transfers.transfer(id, fail);
        return Map.of("status", "done");
    }

    /** STEP 6-a. POST /api/manual?message=nack-me */
    @PostMapping("/manual")
    public Map<String, String> manual(@RequestParam String message) {
        template.send(Topics.MANUAL, message);
        return Map.of("status", "sent");
    }

    /** STEP 6-b. POST /api/batch?count=20 */
    @PostMapping("/batch")
    public Map<String, Object> batch(@RequestParam(defaultValue = "20") int count) {
        for (int i = 0; i < count; i++) template.send(Topics.BATCH, "msg-" + i);
        return Map.of("status", "sent", "count", count);
    }

    /** STEP 7. POST /api/retry?message=fail-me */
    @PostMapping("/retry")
    public Map<String, String> retry(@RequestParam String message) {
        template.send(Topics.RETRY, message);
        return Map.of("status", "sent");
    }

    /**
     * STEP 8·9. 범용 전송: POST /api/send/lab.basic?count=20&keys=5&value=hello
     *  - keys=0 이면 key 없음, keys=N 이면 k0..k(N-1) 를 번갈아 사용, key=k1 로 고정도 가능
     *  - tombstone=true 면 값을 null 로 보냄 (compaction 토픽에서 "삭제" 의미)
     */
    @PostMapping("/send/{topic}")
    public Map<String, Object> send(@PathVariable String topic,
                                    @RequestParam(defaultValue = "1") int count,
                                    @RequestParam(defaultValue = "0") int keys,
                                    @RequestParam(required = false) String key,
                                    @RequestParam(defaultValue = "msg") String value,
                                    @RequestParam(defaultValue = "false") boolean tombstone) {
        if (!topic.startsWith("lab.")) throw new IllegalArgumentException("lab.* 토픽만 허용");
        for (int i = 0; i < count; i++) {
            String k = key != null ? key : (keys > 0 ? "k" + (i % keys) : null);
            template.send(topic, k, tombstone ? null : value + "-" + i);
        }
        return Map.of("status", "sent", "topic", topic, "count", count);
    }

    /** STEP 8. 파티션별 leader/replicas/isr/offset */
    @GetMapping("/admin/topics/{topic}")
    public AdminService.TopicView topic(@PathVariable String topic) throws Exception {
        return admin.topic(topic);
    }

    /** STEP 8. 컨슈머 그룹 상태, 멤버별 파티션 할당, 파티션별 lag */
    @GetMapping("/admin/groups/{groupId}")
    public AdminService.GroupView group(@PathVariable String groupId) throws Exception {
        return admin.group(groupId);
    }

    /** STEP 9. 토픽 설정(cleanup.policy, retention.ms 등) */
    @GetMapping("/admin/topics/{topic}/configs")
    public Map<String, String> configs(@PathVariable String topic) throws Exception {
        return admin.configs(topic);
    }

    /** STEP 9. 토픽의 현재 남아있는 메시지 전체 (compaction/retention 결과 확인) */
    @GetMapping("/admin/topics/{topic}/snapshot")
    public List<AdminService.RecordView> snapshot(@PathVariable String topic,
                                                  @RequestParam(defaultValue = "200") int limit) {
        return admin.snapshot(topic, limit);
    }

    @GetMapping("/events")
    public List<EventLog.Entry> events() {
        return log.all();
    }
}
