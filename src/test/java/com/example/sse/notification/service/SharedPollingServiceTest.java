package com.example.sse.notification.service;

import com.example.sse.notification.client.ThirdPartyClient;
import com.example.sse.notification.dto.ThirdPartyStatusResponse;
import com.example.sse.notification.metrics.NotificationMetricsService;
import com.example.sse.notification.model.PollStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.concurrent.TimeoutException;

import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SharedPollingServiceTest {

    @Mock
    private ThirdPartyClient thirdPartyClient;

    @Mock
    private NotificationMetricsService metricsService;

    private SharedPollingService sharedPollingService;

    @BeforeEach
    void setUp() {
        sharedPollingService = new SharedPollingService(thirdPartyClient, metricsService);
        ReflectionTestUtils.setField(sharedPollingService, "pollInterval", Duration.ofMillis(100));
        ReflectionTestUtils.setField(sharedPollingService, "overallTimeout", Duration.ofMillis(300));
    }

    @Test
    void createPollingPipeline_emitsUntilSuccess_thenCompletes() {
        ThirdPartyStatusResponse pending = ThirdPartyStatusResponse.builder()
                .requestId("req-1")
                .status(PollStatus.PENDING)
                .build();

        ThirdPartyStatusResponse success = ThirdPartyStatusResponse.builder()
                .requestId("req-1")
                .status(PollStatus.SUCCESS)
                .referenceId("REF-123")
                .build();

        when(thirdPartyClient.fetchStatus("req-1"))
                .thenReturn(Mono.just(pending))
                .thenReturn(Mono.just(success));

        StepVerifier.create(sharedPollingService.createPollingPipeline("req-1"))
                .expectNextMatches(res -> res.getStatus() == PollStatus.PENDING)
                .expectNextMatches(res -> res.getStatus() == PollStatus.SUCCESS)
                .verifyComplete();
    }

    @Test
    void createPollingPipeline_timesOutIfNoResponseReceivedInTimeoutWindow() {
        ReflectionTestUtils.setField(sharedPollingService, "pollInterval", Duration.ofMillis(50));
        ReflectionTestUtils.setField(sharedPollingService, "overallTimeout", Duration.ofMillis(150));

        when(thirdPartyClient.fetchStatus("req-timeout"))
                .thenReturn(Mono.never());

        StepVerifier.create(sharedPollingService.createPollingPipeline("req-timeout"))
                .expectError(TimeoutException.class)
                .verify();
    }
}
