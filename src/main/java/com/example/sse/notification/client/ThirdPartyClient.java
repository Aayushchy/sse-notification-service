package com.example.sse.notification.client;

import com.example.sse.notification.dto.ThirdPartyStatusResponse;
import com.example.sse.notification.exception.ThirdPartyException;
import com.example.sse.notification.exception.ThirdPartyNotFoundException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatusCode;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;

@Slf4j
@Component
public class ThirdPartyClient {

    private final WebClient webClient;

    @Value("${app.polling.mock-third-party-url}")
    private String mockThirdPartyUrl;

    @Value("${app.polling.webclient.max-retry-attempts:3}")
    private int maxRetryAttempts;

    @Value("${app.polling.webclient.backoff-first-attempt:500ms}")
    private Duration backoffFirstAttempt;


    /**
     * Fetches the status of a third-party process asynchronously for a given request ID.
     *
     * <p><strong>Operator Selection Rationale:</strong>
     * <ul>
     *   <li>{@code webClient.get().uri(...).retrieve()}: Initiates a non-blocking HTTP GET request
     *       and provides access to the response status and body.</li>
     *   <li>{@code onStatus()}: Intercepts HTTP error status codes (4xx/5xx) to map them into domain-specific
     *       exceptions (e.g., throwing {@link ThirdPartyNotFoundException} for 404s to skip retries).</li>
     *   <li>{@code bodyToMono()}: Extracts and deserializes the JSON response body into a {@link Mono} of
     *       {@link ThirdPartyStatusResponse}.</li>
     *   <li>{@code retryWhen(Retry.backoff(...))}: Applies an exponential backoff strategy for transient failures,
     *       filtered to ignore non-retryable exceptions like 404 Not Found.</li>
     *   <li>{@code doBeforeRetry()}: A side-effect operator used to log retry attempts before each retry execution.</li>
     *   <li>{@code doOnSuccess()}: A side-effect operator executed when the status is retrieved successfully.</li>
     *   <li>{@code doOnError()}: A side-effect operator executed when the pipeline terminates with an unhandled error.</li>
     * </ul>
     *
     * @param requestId the unique identifier for tracking the third-party status request
     * @return a {@link Mono} emitting the {@link ThirdPartyStatusResponse} upon completion
     * @throws ThirdPartyNotFoundException if the third-party returns a 404 status code
     * @throws ThirdPartyException if the third-party returns any other 4xx or 5xx status code
     */
    public ThirdPartyClient(WebClient webClient) {
        this.webClient = webClient;
    }

    public Mono<ThirdPartyStatusResponse> fetchStatus(String requestId) {
        String url = mockThirdPartyUrl + "/" + requestId;
        log.info("Polling third-party status API at URL: {}", url);

        return webClient.get()
                .uri(url)
                .retrieve()
                .onStatus(HttpStatusCode::is4xxClientError, response -> {
                    if (response.statusCode().value() == 404) {
                        log.warn("Third-party returned 404 for requestId: {}", requestId);
                        return Mono.error(new ThirdPartyNotFoundException(requestId, "Request ID not found in third-party service: " + requestId));
                    }
                    return Mono.error(new ThirdPartyException("Client error from third party: " + response.statusCode()));
                })
                .onStatus(HttpStatusCode::is5xxServerError, response ->
                        Mono.error(new ThirdPartyException("Server error from third party: " + response.statusCode())))
                .bodyToMono(ThirdPartyStatusResponse.class)
                .retryWhen(Retry.backoff(maxRetryAttempts, backoffFirstAttempt)
                        .filter(throwable -> !(throwable instanceof ThirdPartyNotFoundException))
                        .doBeforeRetry(retrySignal -> log.warn("Retrying third-party fetch for requestId: {}. Attempt #{}",
                                requestId, retrySignal.totalRetries() + 1)))
                .doOnSuccess(res -> log.info("Successfully fetched third-party status for requestId: {}: status={}",
                        requestId, res.getStatus()))
                .doOnError(err -> log.error("Error fetching third-party status for requestId: {}: {}",
                        requestId, err.getMessage()));
    }
}
