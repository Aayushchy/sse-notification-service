package com.example.sse.notification.controller;

import com.example.sse.notification.dto.ThirdPartyStatusResponse;
import com.example.sse.notification.model.PollStatus;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@RestController
@RequestMapping("/mock/status")
public class MockThirdPartyController {

    private final Map<String, AtomicInteger> attemptCounts = new ConcurrentHashMap<>();
    private final Map<String, PollStatus> overrideStatuses = new ConcurrentHashMap<>();

    @GetMapping("/{requestId}")
    public Mono<ResponseEntity<ThirdPartyStatusResponse>> getStatus(@PathVariable String requestId) {
        log.debug("GET /mock/status/{} called", requestId);

        if (requestId.contains("404") || requestId.contains("notfound")) {
            return Mono.just(ResponseEntity.status(HttpStatus.NOT_FOUND).build());
        }

        if (requestId.contains("error") || requestId.contains("500")) {
            return Mono.just(ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build());
        }

        if (overrideStatuses.containsKey(requestId)) {
            PollStatus status = overrideStatuses.get(requestId);
            return Mono.just(ResponseEntity.ok(buildResponse(requestId, status)));
        }

        int attempt = attemptCounts.computeIfAbsent(requestId, k -> new AtomicInteger(0)).incrementAndGet();

        // Default behavior: Transition to SUCCESS after 2 polling attempts
        if (attempt >= 3) {
            log.info("Mock status for requestId: {} transitioned to SUCCESS on attempt #{}",
                    requestId, attempt);
            return Mono.just(ResponseEntity.ok(buildResponse(requestId, PollStatus.SUCCESS)));
        }

        log.debug("Mock status for requestId: {} is PENDING (attempt #{})",
                requestId, attempt);
        return Mono.just(ResponseEntity.ok(buildResponse(requestId, PollStatus.PENDING)));
    }

    @PostMapping("/{requestId}/complete")
    public Mono<ResponseEntity<String>> forceComplete(@PathVariable String requestId) {
        overrideStatuses.put(requestId, PollStatus.SUCCESS);
        log.info("Explicitly forced requestId: {} to SUCCESS status", requestId);
        return Mono.just(ResponseEntity.ok("Status updated to SUCCESS for " + requestId));
    }

    @PostMapping("/{requestId}/reset")
    public Mono<ResponseEntity<String>> reset(@PathVariable String requestId) {
        attemptCounts.remove(requestId);
        overrideStatuses.remove(requestId);
        log.info("Reset mock status state for requestId: {}", requestId);
        return Mono.just(ResponseEntity.ok("State reset for " + requestId));
    }

    private ThirdPartyStatusResponse buildResponse(String requestId, PollStatus status) {
        return ThirdPartyStatusResponse.builder()
                .requestId(requestId)
                .status(status)
                .referenceId(status == PollStatus.SUCCESS ? "REF-" + Math.abs(requestId.hashCode()) : null)
                .amount(status == PollStatus.SUCCESS ? new BigDecimal("100.00") : null)
                .message(status == PollStatus.SUCCESS ? "Transaction processed successfully" : "Processing request")
                .build();
    }
}
