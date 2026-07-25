package com.example.sse.notification.controller;

import com.example.sse.notification.dto.SseEventPayload;
import com.example.sse.notification.service.SseNotificationService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@Slf4j
@RestController
public class SseNotificationController {

    private final SseNotificationService notificationService;

    public SseNotificationController(SseNotificationService notificationService) {
        this.notificationService = notificationService;
    }

    /**
     * Subscribes client to Server-Sent Events (SSE) stream for target requestId.
     * Output format: text/event-stream
     *
     * @param requestId Unique request tracking identifier
     * @return Flux of ServerSentEvent containing SseEventPayload
     */
    @GetMapping(path = "/subscribe/{requestId}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<SseEventPayload>> subscribe(@PathVariable String requestId) {
        log.info("GET /subscribe/{} request received", requestId);
        return notificationService.subscribe(requestId);
    }
}
