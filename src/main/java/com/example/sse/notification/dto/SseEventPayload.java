package com.example.sse.notification.dto;

import com.example.sse.notification.model.SseEventType;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SseEventPayload {
    private String eventType;
    private String requestId;
    private Object data;
    private String threadName;
    @Builder.Default
    private Instant timestamp = Instant.now();

    public static SseEventPayload of(SseEventType type, String requestId, Object data) {
        return SseEventPayload.builder()
                .eventType(type.getValue())
                .requestId(requestId)
                .data(data)
                .threadName(Thread.currentThread().getName())
                .timestamp(Instant.now())
                .build();
    }

    public static SseEventPayload heartbeat(String requestId) {
        return SseEventPayload.builder()
                .eventType(SseEventType.HEARTBEAT.getValue())
                .requestId(requestId)
                .data("ping")
                .threadName(Thread.currentThread().getName())
                .timestamp(Instant.now())
                .build();
    }
}
