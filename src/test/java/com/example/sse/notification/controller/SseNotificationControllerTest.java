package com.example.sse.notification.controller;

import com.example.sse.notification.dto.SseEventPayload;
import com.example.sse.notification.dto.ThirdPartyStatusResponse;
import com.example.sse.notification.model.PollStatus;
import com.example.sse.notification.model.SseEventType;
import com.example.sse.notification.service.RequestDeduplicationManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import static org.mockito.Mockito.when;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
class SseNotificationControllerTest {

    @Autowired
    private WebTestClient webTestClient;

    @MockBean
    private RequestDeduplicationManager deduplicationManager;

    @Test
    void subscribe_returnsSseStream_andEmitsCompletedEvent() {
        String requestId = "test-sse-1";

        ThirdPartyStatusResponse successResponse = ThirdPartyStatusResponse.builder()
                .requestId(requestId)
                .status(PollStatus.SUCCESS)
                .referenceId("REF-999")
                .build();

        when(deduplicationManager.getOrCreateSharedStream(requestId))
                .thenReturn(Flux.just(successResponse));

        Flux<ServerSentEvent<SseEventPayload>> resultFlux = webTestClient.get()
                .uri("/subscribe/" + requestId)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM)
                .returnResult(new ParameterizedTypeReference<ServerSentEvent<SseEventPayload>>() {})
                .getResponseBody();

        StepVerifier.create(resultFlux)
                .expectNextMatches(event -> SseEventType.COMPLETED.getValue().equals(event.event()) &&
                        requestId.equals(event.data().getRequestId()))
                .verifyComplete();
    }
}
