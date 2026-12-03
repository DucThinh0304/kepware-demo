package com.fpt.kepware.service;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fpt.kepware.config.KepwareRetryProperties;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.retry.RetryException;
import org.springframework.core.retry.RetryListener;
import org.springframework.core.retry.RetryPolicy;
import org.springframework.core.retry.RetryTemplate;
import org.springframework.core.retry.Retryable;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;

/**
 * All HTTP calls to the Kepware Configuration API go through here.
 *
 * Every Kepware object (channel, device, tag group, tag) is addressed by an
 * "item" URI template whose last variable is the object's own name, e.g.
 * "/project/channels/{channel}/devices/{device}". The collection URI is the
 * same template without its last segment.
 *
 * Transient failures (socket drops, timeouts, HTTP 5xx) are retried with exponential
 * backoff via Spring Framework 7's native {@link RetryTemplate}. Client errors (4xx)
 * are never retried. Write/delete operations also verify Kepware state on socket drops
 * because Kepware sometimes applies a change before closing the connection.
 */
@Component
public class KepwareClient {

    public static final String NAME = "common.ALLTYPES_NAME";
    public static final String DESCRIPTION = "common.ALLTYPES_DESCRIPTION";

    private static final Logger log = LoggerFactory.getLogger(KepwareClient.class);

    private final RestClient rest;
    private final ObjectMapper json;
    private final RetryTemplate retryTemplate;

    public KepwareClient(RestClient rest, ObjectMapper json) {
        this(rest, json, KepwareRetryProperties.defaults());
    }

    @Autowired
    public KepwareClient(
            @Qualifier("kepwareRestClient") RestClient rest,
            ObjectMapper json,
            KepwareRetryProperties retryProps) {
        this.rest = rest;
        this.json = json;
        this.retryTemplate = buildRetryTemplate(retryProps);
    }

    /** A request body that already contains the object's name. */
    public ObjectNode newBody(String name) {
        return json.createObjectNode().put(NAME, name);
    }

    public Object get(String itemUri, Object... itemVars) {
        return executeWithRetry("GET " + itemUri, () -> rest.get().uri(itemUri, itemVars)
                .accept(MediaType.APPLICATION_JSON)
                .retrieve()
                .body(Object.class));
    }

    public Object list(String itemUri, Object... parentVars) {
        return get(collectionOf(itemUri), parentVars);
    }

    /** POST to the collection, then return the created object. */
    public Object create(String itemUri, ObjectNode body, Object... parentVars) {
        Object[] newItemVars = withLast(parentVars, parentVars.length, body.get(NAME).asText());
        return executeWithRetry("POST " + collectionOf(itemUri), () -> {
            try {
                send(HttpMethod.POST, collectionOf(itemUri), body, parentVars);
            } catch (ResourceAccessException dropped) {
                Object existing = checkExistsOrNull(itemUri, newItemVars);
                if (existing != null) {
                    log.atInfo()
                            .addKeyValue("event", "kepware_create_confirmed_after_drop")
                            .addKeyValue("uri", itemUri)
                            .log("Kepware dropped connection after POST, confirmed resource exists");
                    return existing;
                }
                throw dropped;
            }
            return get(itemUri, newItemVars);
        });
    }

    /** PUT to the object (Kepware requires its current PROJECT_ID), then return it under its possibly new name. */
    public Object update(String itemUri, ObjectNode body, Object... itemVars) {
        body.set("PROJECT_ID", currentProjectId(itemUri, itemVars));
        Object[] newItemVars = withLast(itemVars, itemVars.length - 1, body.get(NAME).asText());
        return executeWithRetry("PUT " + itemUri, () -> {
            try {
                send(HttpMethod.PUT, itemUri, body, itemVars);
            } catch (ResourceAccessException dropped) {
                Object updated = checkExistsOrNull(itemUri, newItemVars);
                if (updated != null) {
                    log.atInfo()
                            .addKeyValue("event", "kepware_update_confirmed_after_drop")
                            .addKeyValue("uri", itemUri)
                            .log("Kepware dropped connection after PUT, confirmed updated resource");
                    return updated;
                }
                throw dropped;
            }
            return get(itemUri, newItemVars);
        });
    }

    public void delete(String itemUri, Object... itemVars) {
        AtomicInteger attempt = new AtomicInteger(0);
        executeWithRetry("DELETE " + itemUri, () -> {
            int currentAttempt = attempt.incrementAndGet();
            try {
                rest.delete().uri(itemUri, itemVars).retrieve().toBodilessEntity();
            } catch (RestClientResponseException responseError) {
                if (currentAttempt > 1 && responseError.getStatusCode().value() == 404) {
                    return null; // previous attempt succeeded before returning a transient error
                }
                throw responseError;
            } catch (ResourceAccessException dropped) {
                if (isConfirmedGone(itemUri, itemVars)) {
                    log.atInfo()
                            .addKeyValue("event", "kepware_delete_confirmed_after_drop")
                            .addKeyValue("uri", itemUri)
                            .log("Kepware dropped connection after DELETE, confirmed resource is gone");
                    return null;
                }
                throw dropped;
            }
            return null;
        });
    }

    private void send(HttpMethod method, String uri, ObjectNode body, Object... vars) {
        String payload = body.toString();
        rest.method(method).uri(uri, vars)
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON)
                // explicit length so the body is not sent chunked
                .header(HttpHeaders.CONTENT_LENGTH,
                        String.valueOf(payload.getBytes(StandardCharsets.UTF_8).length))
                .body(payload)
                .retrieve()
                .toBodilessEntity();
    }

    private Object checkExistsOrNull(String itemUri, Object... itemVars) {
        try {
            return rest.get().uri(itemUri, itemVars)
                    .accept(MediaType.APPLICATION_JSON)
                    .retrieve()
                    .body(Object.class);
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private boolean isConfirmedGone(String itemUri, Object... itemVars) {
        try {
            rest.get().uri(itemUri, itemVars)
                    .accept(MediaType.APPLICATION_JSON)
                    .retrieve()
                    .body(Object.class);
            return false;
        } catch (RestClientResponseException check) {
            return check.getStatusCode().value() == 404;
        } catch (RuntimeException ignored) {
            return false;
        }
    }

    private JsonNode currentProjectId(String itemUri, Object... itemVars) {
        // Read as text and parse ourselves so the exact numeric value is preserved.
        String current = executeWithRetry("GET PROJECT_ID " + itemUri, () -> rest.get().uri(itemUri, itemVars)
                .accept(MediaType.APPLICATION_JSON)
                .retrieve()
                .body(String.class));
        if (current == null || current.isBlank()) {
            throw new IllegalStateException("Kepware returned an empty response for " + Arrays.toString(itemVars));
        }
        JsonNode projectId;
        try {
            projectId = json.readTree(current).get("PROJECT_ID");
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Unable to parse Kepware response", e);
        }
        if (projectId == null || projectId.isNull()) {
            throw new IllegalStateException("PROJECT_ID was not found for " + Arrays.toString(itemVars));
        }
        return projectId;
    }

    private <T> T executeWithRetry(String operation, Retryable<T> action) {
        long startNs = System.nanoTime();
        try {
            T result = retryTemplate.execute(action);
            long durationMs = (System.nanoTime() - startNs) / 1_000_000L;
            log.atDebug()
                    .addKeyValue("event", "kepware_api_ok")
                    .addKeyValue("operation", operation)
                    .addKeyValue("durationMs", durationMs)
                    .log("Kepware API call succeeded");
            return result;
        } catch (RetryException e) {
            Throwable cause = e.getCause();
            long durationMs = (System.nanoTime() - startNs) / 1_000_000L;
            log.atError()
                    .addKeyValue("event", "kepware_api_failed")
                    .addKeyValue("operation", operation)
                    .addKeyValue("retries", e.getRetryCount())
                    .addKeyValue("durationMs", durationMs)
                    .addKeyValue("error", cause != null ? cause.getMessage() : e.getMessage())
                    .log("Kepware API call failed");
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new IllegalStateException("Kepware API call failed for " + operation, cause != null ? cause : e);
        }
    }

    static boolean isRetryable(Throwable error) {
        if (error instanceof ResourceAccessException) {
            return true;
        }
        if (error instanceof RestClientResponseException responseError) {
            return responseError.getStatusCode().is5xxServerError();
        }
        return false;
    }

    private static RetryTemplate buildRetryTemplate(KepwareRetryProperties props) {
        long maxRetries = Math.max(0L, props.maxAttempts() - 1L);
        RetryPolicy policy = RetryPolicy.builder()
                .maxRetries(maxRetries)
                .delay(Duration.ofMillis(props.initialDelayMs()))
                .multiplier(props.multiplier())
                .maxDelay(Duration.ofMillis(props.maxDelayMs()))
                .predicate(KepwareClient::isRetryable)
                .build();

        RetryTemplate template = new RetryTemplate(policy);
        template.setRetryListener(new RetryListener() {
            @Override
            public void onRetryFailure(RetryPolicy retryPolicy, Retryable<?> retryable, Throwable throwable) {
                if (isRetryable(throwable)) {
                    log.atWarn()
                            .addKeyValue("event", "kepware_api_retry")
                            .addKeyValue("errorType", throwable.getClass().getSimpleName())
                            .addKeyValue("error", throwable.getMessage())
                            .log("Transient Kepware error detected; will retry if attempts remain");
                }
            }
        });
        return template;
    }

    private static String collectionOf(String itemUri) {
        return itemUri.substring(0, itemUri.lastIndexOf('/'));
    }

    private static Object[] withLast(Object[] vars, int length, Object last) {
        Object[] result = Arrays.copyOf(vars, length + 1);
        result[length] = last;
        return result;
    }
}
