package com.example.kafkalab.scenario;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/** 주문 (PLACED → PAID | PAYMENT_FAILED) */
@Entity
@Table(name = "shop_orders")
public class OrderEntity {
    @Id private String id;
    private String customerId;
    private int amount;
    private String status;

    protected OrderEntity() {}

    public OrderEntity(String id, String customerId, int amount, String status) {
        this.id = id;
        this.customerId = customerId;
        this.amount = amount;
        this.status = status;
    }

    public String getId() { return id; }
    public String getCustomerId() { return customerId; }
    public int getAmount() { return amount; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
}
