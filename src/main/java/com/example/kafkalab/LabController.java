package com.example.kafkalab;

import com.example.kafkalab.basic.BasicProducer;
import com.example.kafkalab.common.EventLog;
import com.example.kafkalab.order.Order;
import com.example.kafkalab.order.OrderProducer;
import java.util.List;
import java.util.Map;
import org.springframework.web.bind.annotation.*;

/** 실습용 REST API. curl 로 메시지를 보내고 /api/events 로 결과를 확인 */
@RestController
@RequestMapping("/api")
public class LabController {
    private final BasicProducer basic;
    private final OrderProducer orders;
    private final EventLog log;

    public LabController(BasicProducer basic, OrderProducer orders, EventLog log) {
        this.basic = basic;
        this.orders = orders;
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

    @GetMapping("/events")
    public List<EventLog.Entry> events() {
        return log.all();
    }
}
