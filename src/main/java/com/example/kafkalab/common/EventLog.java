package com.example.kafkalab.common;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import org.springframework.stereotype.Component;

/** 학습용: 프로듀서/컨슈머에서 일어난 일을 메모리에 기록해 GET /api/events 로 확인 */
@Component
public class EventLog {
    public record Entry(Instant at, String type, String detail) {}

    private static final int MAX = 100;
    private final LinkedList<Entry> entries = new LinkedList<>();

    public synchronized void add(String type, String detail) {
        entries.addFirst(new Entry(Instant.now(), type, detail));
        if (entries.size() > MAX) entries.removeLast();
    }

    public synchronized List<Entry> all() {
        return Collections.unmodifiableList(new ArrayList<>(entries));
    }
}
