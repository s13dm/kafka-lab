package com.example.kafkalab.scenario;

/** 주문 생성 이벤트. eventId 는 컨슈머가 "이미 처리했는지" 판단하는 멱등성 키 */
public record OrderPlaced(String eventId, String orderId, String customerId, int amount) {}
