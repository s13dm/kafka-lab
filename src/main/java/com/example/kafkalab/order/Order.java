package com.example.kafkalab.order;

/** STEP 2. JSON 으로 직렬화되는 메시지 객체 */
public record Order(String orderId, String customerId, int amount) {}
