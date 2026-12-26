package com.example.kafkalab.scenario;

/** 결제 결과 이벤트 */
public record PaymentResult(String eventId, String orderId, boolean success, String reason) {}
