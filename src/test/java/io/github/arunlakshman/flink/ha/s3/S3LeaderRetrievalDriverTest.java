package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.runtime.leaderelection.LeaderInformation;
import org.apache.flink.runtime.leaderretrieval.LeaderRetrievalEventHandler;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class S3LeaderRetrievalDriverTest {

    private static final String BUCKET = "bucket-a";
    private static final String LEADER_PATH = "flink-ha/cluster-a/leader/resource_manager";

    @Test
    void constructorEmitsCurrentLeaderFromInitialPoll() throws Exception {
        S3AsyncClient s3Client = mock(S3AsyncClient.class);
        S3HaContext context = mock(S3HaContext.class);
        LeaderRetrievalEventHandler eventHandler = mock(LeaderRetrievalEventHandler.class);
        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn(BUCKET);
        when(s3Client.getObject(any(GetObjectRequest.class), anyGetObjectTransformer()))
                .thenReturn(CompletableFuture.completedFuture(responseBytes(leaderPayload("jm-1:6123", UUID.randomUUID()))));

        try (S3LeaderRetrievalDriver ignored = new S3LeaderRetrievalDriver(context, LEADER_PATH, eventHandler)) {
            waitUntil(() -> true, 30);
        }

        verify(eventHandler, atLeast(1)).notifyLeaderAddress(any(LeaderInformation.class));
    }

    @Test
    void pollingDoesNotRenotifyWhenPayloadUnchanged() throws Exception {
        UUID sessionId = UUID.randomUUID();
        S3AsyncClient s3Client = mock(S3AsyncClient.class);
        S3HaContext context = mock(S3HaContext.class);
        LeaderRetrievalEventHandler eventHandler = mock(LeaderRetrievalEventHandler.class);
        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn(BUCKET);
        when(s3Client.getObject(any(GetObjectRequest.class), anyGetObjectTransformer()))
                .thenReturn(CompletableFuture.completedFuture(responseBytes(leaderPayload("jm-1:6123", sessionId))))
                .thenReturn(CompletableFuture.completedFuture(responseBytes(leaderPayload("jm-1:6123", sessionId))))
                .thenReturn(CompletableFuture.completedFuture(responseBytes(leaderPayload("jm-1:6123", sessionId))));

        try (S3LeaderRetrievalDriver ignored = new S3LeaderRetrievalDriver(context, LEADER_PATH, eventHandler)) {
            waitUntil(() -> getObjectCalls(s3Client) >= 3, 800);
        }

        verify(eventHandler, times(1)).notifyLeaderAddress(any(LeaderInformation.class));
    }

    @Test
    void pollingNotifiesWhenLeaderChanges() throws Exception {
        S3AsyncClient s3Client = mock(S3AsyncClient.class);
        S3HaContext context = mock(S3HaContext.class);
        LeaderRetrievalEventHandler eventHandler = mock(LeaderRetrievalEventHandler.class);
        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn(BUCKET);
        when(s3Client.getObject(any(GetObjectRequest.class), anyGetObjectTransformer()))
                .thenReturn(CompletableFuture.completedFuture(responseBytes(leaderPayload("jm-1:6123", UUID.randomUUID()))))
                .thenReturn(CompletableFuture.completedFuture(responseBytes(leaderPayload("jm-2:6123", UUID.randomUUID()))));

        try (S3LeaderRetrievalDriver ignored = new S3LeaderRetrievalDriver(context, LEADER_PATH, eventHandler)) {
            waitUntil(() -> getObjectCalls(s3Client) >= 2, 800);
        }

        verify(eventHandler, times(2)).notifyLeaderAddress(any(LeaderInformation.class));
    }

    @Test
    void pollingTransitionsToEmptyOnMalformedOrMissingPayload() throws Exception {
        S3AsyncClient s3Client = mock(S3AsyncClient.class);
        S3HaContext context = mock(S3HaContext.class);
        LeaderRetrievalEventHandler eventHandler = mock(LeaderRetrievalEventHandler.class);
        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn(BUCKET);
        when(s3Client.getObject(any(GetObjectRequest.class), anyGetObjectTransformer()))
                .thenReturn(CompletableFuture.completedFuture(responseBytes(leaderPayload("jm-1:6123", UUID.randomUUID()))))
                .thenReturn(CompletableFuture.completedFuture(responseBytes("{invalid-json")))
                .thenReturn(CompletableFuture.failedFuture(s3Exception(404)));

        try (S3LeaderRetrievalDriver ignored = new S3LeaderRetrievalDriver(context, LEADER_PATH, eventHandler)) {
            waitUntil(() -> getObjectCalls(s3Client) >= 3, 900);
        }

        verify(eventHandler, times(2)).notifyLeaderAddress(any(LeaderInformation.class));
    }

    @Test
    void closeIsIdempotentAndStopsFurtherPolling() throws Exception {
        S3AsyncClient s3Client = mock(S3AsyncClient.class);
        S3HaContext context = mock(S3HaContext.class);
        LeaderRetrievalEventHandler eventHandler = mock(LeaderRetrievalEventHandler.class);
        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn(BUCKET);
        when(s3Client.getObject(any(GetObjectRequest.class), anyGetObjectTransformer()))
                .thenReturn(CompletableFuture.completedFuture(responseBytes(leaderPayload("jm-1:6123", UUID.randomUUID()))));

        S3LeaderRetrievalDriver driver = new S3LeaderRetrievalDriver(context, LEADER_PATH, eventHandler);
        waitUntil(() -> getObjectCalls(s3Client) >= 1, 500);

        int beforeClose = getObjectCalls(s3Client);
        driver.close();
        driver.close();
        Thread.sleep(200L);
        int afterClose = getObjectCalls(s3Client);

        assertTrue(afterClose <= beforeClose + 1, "polling should stop after close");
    }

    private static String leaderPayload(String address, UUID sessionId) {
        io.github.arunlakshman.flink.ha.s3.model.LeaderInformation payload =
                new io.github.arunlakshman.flink.ha.s3.model.LeaderInformation(
                        address,
                        sessionId.toString(),
                        System.currentTimeMillis(),
                        60_000L,
                        "resource_manager",
                        "cluster-a",
                        null);
        return S3Utils.encodeLeaderInformation(payload);
    }

    private static ResponseBytes<GetObjectResponse> responseBytes(String payload) {
        return ResponseBytes.fromByteArray(
                GetObjectResponse.builder().eTag("etag").build(),
                payload.getBytes(StandardCharsets.UTF_8));
    }

    private static AwsServiceException s3Exception(int statusCode) {
        return (AwsServiceException) S3Exception.builder().statusCode(statusCode).message("test-exception").build();
    }

    private static AsyncResponseTransformer<GetObjectResponse, ResponseBytes<GetObjectResponse>> anyGetObjectTransformer() {
        return any();
    }

    private static void waitUntil(BooleanSupplier condition, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(20L);
        }
    }

    private static int getObjectCalls(S3AsyncClient s3Client) {
        return org.mockito.Mockito.mockingDetails(s3Client).getInvocations().stream()
                .filter(invocation -> invocation.getMethod().getName().equals("getObject"))
                .mapToInt(ignored -> 1)
                .sum();
    }
}
