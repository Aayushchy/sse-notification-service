package com.example.sse.notification.service;

import com.example.sse.notification.dto.ThirdPartyStatusResponse;
import com.example.sse.notification.model.PollStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class RequestDeduplicationManagerTest {

    @Mock
    private SharedPollingService sharedPollingService;

    private RequestDeduplicationManager deduplicationManager;

    @BeforeEach
    void setUp() {
        deduplicationManager = new RequestDeduplicationManager(sharedPollingService);
    }

    @Test
    void getOrCreateSharedStream_deduplicatesUpstreamPollingCalls() {
        String requestId = "shared-req-1";

        ThirdPartyStatusResponse response = ThirdPartyStatusResponse.builder()
                .requestId(requestId)
                .status(PollStatus.SUCCESS)
                .build();

        // Simulate a polling flux with delay so multiple subscribers connect during active stream
        Flux<ThirdPartyStatusResponse> pipeline = Flux.just(response).delayElements(Duration.ofMillis(100));

        when(sharedPollingService.createPollingPipeline(requestId)).thenReturn(pipeline);

        Flux<ThirdPartyStatusResponse> stream1 = deduplicationManager.getOrCreateSharedStream(requestId);
        Flux<ThirdPartyStatusResponse> stream2 = deduplicationManager.getOrCreateSharedStream(requestId);

        // Verify upstream service was called ONLY once despite 2 stream retrievals
        verify(sharedPollingService, times(1)).createPollingPipeline(requestId);

        // Subscribe both streams
        stream1.subscribe();
        stream2.subscribe();
    }
}
