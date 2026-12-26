package com.example.kafkalab.scenario;

import java.util.List;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/shop")
public class ShopController {
    public record OrderRequest(String customerId, int amount) {}

    private final ShopService shop;
    private final OrderRepository orders;
    private final OutboxRepository outbox;

    public ShopController(ShopService shop, OrderRepository orders, OutboxRepository outbox) {
        this.shop = shop;
        this.orders = orders;
        this.outbox = outbox;
    }

    /** POST /api/shop/orders  {"customerId":"c1","amount":5000}  (10만원 초과면 결제 실패) */
    @PostMapping("/orders")
    public OrderEntity place(@RequestBody OrderRequest req) {
        return shop.place(req.customerId(), req.amount());
    }

    @GetMapping("/orders")
    public List<OrderEntity> orders() {
        return orders.findAll();
    }

    @GetMapping("/orders/{id}")
    public ResponseEntity<OrderEntity> order(@PathVariable String id) {
        return orders.findById(id).map(ResponseEntity::ok).orElse(ResponseEntity.notFound().build());
    }

    @GetMapping("/outbox")
    public List<OutboxEvent> outbox() {
        return outbox.findAll();
    }

    /** 중복 전달 시뮬레이션: outbox 행을 미발행으로 되돌려 같은 이벤트를 Kafka 로 다시 보낸다 */
    @PostMapping("/outbox/{id}/resend")
    @Transactional
    public Map<String, String> resend(@PathVariable Long id) {
        outbox.findById(id).orElseThrow().setSent(false);
        return Map.of("status", "resend scheduled");
    }
}
