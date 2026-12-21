package com.example.kafkalab.tx;

/** STEP 5. 송금 이벤트. step = WITHDRAW(출금) / DEPOSIT(입금) */
public record Transfer(String id, String from, String to, int amount, String step) {}
