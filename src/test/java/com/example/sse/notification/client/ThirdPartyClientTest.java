package com.example.sse.notification.client;

import com.example.sse.notification.dto.ThirdPartyStatusResponse;
import com.example.sse.notification.exception.ThirdPartyNotFoundException;
import com.example.sse.notification.model.PollStatus;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.time.Duration;

class ThirdPartyClientTest {

    private MockWebServer mockWebServer;
    private ThirdPartyClient thirdPartyClient;

    @BeforeEach
    void setUp() throws IOException {
        mockWebServer = new MockWebServer();
        mockWebServer.start();

        WebClient webClient = WebClient.builder().build();
        thirdPartyClient = new ThirdPartyClient(webClient);
        ReflectionTestUtils.setField(thirdPartyClient, "mockThirdPartyUrl", mockWebServer.url("/mock/status").toString());
        ReflectionTestUtils.setField(thirdPartyClient, "maxRetryAttempts", 2);
        ReflectionTestUtils.setField(thirdPartyClient, "backoffFirstAttempt", Duration.ofMillis(100));
    }

    @AfterEach
    void tearDown() throws IOException {
        mockWebServer.shutdown();
    }

    @Test
    void fetchStatus_returnsPendingResponse() {
        String json = """
                {
                  "requestId": "req-123",
                  "status": "PENDING"
                }
                """;
        mockWebServer.enqueue(new MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "application/json")
                .setBody(json));

        StepVerifier.create(thirdPartyClient.fetchStatus("req-123"))
                .expectNextMatches(res -> res.getRequestId().equals("req-123") && res.getStatus() == PollStatus.PENDING)
                .verifyComplete();
    }

    @Test
    void fetchStatus_returnsSuccessResponse() {
        String json = """
                {
                  "requestId": "req-123",
                  "status": "SUCCESS",
                  "referenceId": "ABC123",
                  "amount": 100
                }
                """;
        mockWebServer.enqueue(new MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "application/json")
                .setBody(json));

        StepVerifier.create(thirdPartyClient.fetchStatus("req-123"))
                .expectNextMatches(res -> res.getStatus() == PollStatus.SUCCESS && "ABC123".equals(res.getReferenceId()))
                .verifyComplete();
    }

    @Test
    void fetchStatus_returns404_throwsThirdPartyNotFoundException() {
        mockWebServer.enqueue(new MockResponse().setResponseCode(404));

        StepVerifier.create(thirdPartyClient.fetchStatus("req-404"))
                .expectError(ThirdPartyNotFoundException.class)
                .verify();
    }
}
