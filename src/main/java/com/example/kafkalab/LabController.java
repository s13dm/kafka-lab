package com.example.kafkalab;

import com.example.kafkalab.basic.BasicProducer;
import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.order.Order;
import com.example.kafkalab.config.Topics;
import com.example.kafkalab.order.OrderProducer;
import com.example.kafkalab.tx.TransferService;
import org.springframework.kafka.core.KafkaTemplate;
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
    private final EventLog log;

    public LabController(BasicProducer basic, OrderProducer orders, TransferService transfers,
                         KafkaTemplate<String, Object> template, EventLog log) {
        this.basic = basic;
        this.orders = orders;
        this.transfers = transfers;
        this.template = template;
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

    @GetMapping("/events")
    public List<EventLog.Entry> events() {
        return log.all();
    }
}
