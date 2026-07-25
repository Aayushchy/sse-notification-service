package com.example.sse.notification.exception;

public class ThirdPartyNotFoundException extends RuntimeException {
    private final String requestId;

    public ThirdPartyNotFoundException(String requestId, String message) {
        super(message);
        this.requestId = requestId;
    }

    public String getRequestId() {
        return requestId;
    }
}
