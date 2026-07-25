package com.example.sse.notification.exception;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.Map;

@Slf4j
@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(ThirdPartyNotFoundException.class)
    public Mono<ResponseEntity<Map<String, Object>>> handleNotFound(ThirdPartyNotFoundException ex) {
        log.warn("Handled ThirdPartyNotFoundException: {}", ex.getMessage());
        return Mono.just(ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of(
                "error", "NOT_FOUND",
                "message", ex.getMessage(),
                "requestId", ex.getRequestId(),
                "timestamp", Instant.now()
        )));
    }

    @ExceptionHandler(ThirdPartyException.class)
    public Mono<ResponseEntity<Map<String, Object>>> handleThirdPartyError(ThirdPartyException ex) {
        log.error("Handled ThirdPartyException: {}", ex.getMessage());
        return Mono.just(ResponseEntity.status(HttpStatus.BAD_GATEWAY).body(Map.of(
                "error", "THIRD_PARTY_ERROR",
                "message", ex.getMessage(),
                "timestamp", Instant.now()
        )));
    }

    @ExceptionHandler(Exception.class)
    public Mono<ResponseEntity<Map<String, Object>>> handleGeneric(Exception ex) {
        log.error("Handled unexpected exception: ", ex);
        return Mono.just(ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(Map.of(
                "error", "INTERNAL_SERVER_ERROR",
                "message", ex.getMessage() != null ? ex.getMessage() : "Unexpected error occurred",
                "timestamp", Instant.now()
        )));
    }
}
