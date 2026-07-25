package com.example.sse.notification.model;

public enum SseEventType {
    HEARTBEAT("heartbeat"),
    COMPLETED("completed"),
    TIMEOUT("timeout"),
    ERROR("error"),
    FAILED("failed");

    private final String value;

    SseEventType(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }
}
