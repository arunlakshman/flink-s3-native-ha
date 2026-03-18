package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.leaderelection.LeaderElectionDriver;
import org.apache.flink.runtime.leaderelection.LeaderInformation;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class S3LeaderElectionDriverTest {

    private static final String BUCKET = "bucket-a";
    private static final String CLUSTER_PATH = "flink-ha/cluster-a";
    private static final String CLUSTER_ID = "cluster-a";
    private static final String COMPONENT_ID = "resource_manager";
    private static final String LEADER_PATH = CLUSTER_PATH + "/leader/" + COMPONENT_ID;

    private S3AsyncClient s3Client;
    private S3HaContext context;
    private LeaderElectionDriver.Listener listener;
    private S3LeaderElectionDriver driver;

    @BeforeEach
    void setUp() {
        s3Client = mock(S3AsyncClient.class);
        context = mock(S3HaContext.class);
        listener = mock(LeaderElectionDriver.Listener.class);

        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn(BUCKET);
        when(context.getClusterPath()).thenReturn(CLUSTER_PATH);
        when(context.getClusterId()).thenReturn(CLUSTER_ID);
        when(context.getConfiguration()).thenReturn(new Configuration());
        when(context.getLeaderPath(COMPONENT_ID)).thenReturn(LEADER_PATH);

        driver = new S3LeaderElectionDriver(context, listener);
    }

    @Test
    void publishLeaderInformation_createsLeaderObject_whenAbsent() {
        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-1").build()));

        driver.publishLeaderInformation(COMPONENT_ID, knownLeaderInformation("leader-a:6123"));

        verify(s3Client).putObject(
                org.mockito.ArgumentMatchers.<PutObjectRequest>argThat(
                        request ->
                                request.key().equals(LEADER_PATH)
                                        && getHeaderValues(request, "If-None-Match").equals(List.of("*"))),
                any(AsyncRequestBody.class));
    }

    @Test
    void publishLeaderInformation_updatesLeaderObject_whenVersionMatches() {
        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-1").build()))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-2").build()));

        driver.publishLeaderInformation(COMPONENT_ID, knownLeaderInformation("leader-a:6123"));
        driver.publishLeaderInformation(COMPONENT_ID, knownLeaderInformation("leader-b:6123"));

        verify(s3Client, times(2)).putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));
        verify(s3Client).putObject(
                org.mockito.ArgumentMatchers.<PutObjectRequest>argThat(
                        request ->
                                request.key().equals(LEADER_PATH)
                                        && getHeaderValues(request, "If-Match").equals(List.of("etag-1"))),
                any(AsyncRequestBody.class));
    }

    @Test
    void publishLeaderInformation_revokesLeadership_onVersionConflict412() {
        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-1").build()))
                .thenReturn(CompletableFuture.failedFuture(awsServiceException(412)));

        driver.publishLeaderInformation(COMPONENT_ID, knownLeaderInformation("leader-a:6123"));
        driver.publishLeaderInformation(COMPONENT_ID, knownLeaderInformation("leader-b:6123"));

        verify(listener).onRevokeLeadership();
        assertFalse(driver.hasLeadership());
    }

    @Test
    void hasLeadership_returnsTrue_whenStoredPayloadMatchesAndLeaseIsValid() {
        LeaderInformation ownInfo = knownLeaderInformation("leader-a:6123");
        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-1").build()));
        when(s3Client.getObject(
                any(GetObjectRequest.class),
                org.mockito.ArgumentMatchers.<
                                AsyncResponseTransformer<
                                        GetObjectResponse, ResponseBytes<GetObjectResponse>>>
                        any()))
                .thenReturn(CompletableFuture.completedFuture(responseBytes(
                        createPayload(ownInfo.getLeaderAddress(), ownInfo.getLeaderSessionID(), 60000L))));

        driver.publishLeaderInformation(COMPONENT_ID, ownInfo);

        assertTrue(driver.hasLeadership());
    }

    @Test
    void hasLeadership_returnsFalse_whenStoredLeaseExpired() {
        LeaderInformation ownInfo = knownLeaderInformation("leader-a:6123");
        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-1").build()));
        when(s3Client.getObject(
                any(GetObjectRequest.class),
                org.mockito.ArgumentMatchers.<
                                AsyncResponseTransformer<
                                        GetObjectResponse, ResponseBytes<GetObjectResponse>>>
                        any()))
                .thenReturn(CompletableFuture.completedFuture(responseBytes(
                        createPayload(ownInfo.getLeaderAddress(), ownInfo.getLeaderSessionID(), -1L))));

        driver.publishLeaderInformation(COMPONENT_ID, ownInfo);

        assertFalse(driver.hasLeadership());
    }

    @Test
    void deleteLeaderInformation_removesRecord_whenDriverOwnsLeadership() {
        LeaderInformation ownInfo = knownLeaderInformation("leader-a:6123");
        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-1").build()));
        when(s3Client.getObject(
                any(GetObjectRequest.class),
                org.mockito.ArgumentMatchers.<
                                AsyncResponseTransformer<
                                        GetObjectResponse, ResponseBytes<GetObjectResponse>>>
                        any()))
                .thenReturn(CompletableFuture.completedFuture(responseBytes(
                        createPayload(ownInfo.getLeaderAddress(), ownInfo.getLeaderSessionID(), 60000L))));
        when(s3Client.deleteObject(any(DeleteObjectRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));

        driver.publishLeaderInformation(COMPONENT_ID, ownInfo);
        driver.deleteLeaderInformation(COMPONENT_ID);

        verify(s3Client).deleteObject(
                org.mockito.ArgumentMatchers.<DeleteObjectRequest>argThat(
                        request -> request.key().equals(LEADER_PATH)));
    }

    @Test
    void deleteLeaderInformation_doesNotRemoveRecord_whenLeadershipOwnedByAnotherSession() {
        LeaderInformation ownInfo = knownLeaderInformation("leader-a:6123");
        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-1").build()));
        when(s3Client.getObject(
                any(GetObjectRequest.class),
                org.mockito.ArgumentMatchers.<
                                AsyncResponseTransformer<
                                        GetObjectResponse, ResponseBytes<GetObjectResponse>>>
                        any()))
                .thenReturn(CompletableFuture.completedFuture(responseBytes(
                        createPayload(ownInfo.getLeaderAddress(), UUID.randomUUID(), 60000L))));

        driver.publishLeaderInformation(COMPONENT_ID, ownInfo);
        driver.deleteLeaderInformation(COMPONENT_ID);

        verify(s3Client, never()).deleteObject(any(DeleteObjectRequest.class));
    }

    @Test
    void close_isIdempotent_andReleasesResources() throws Exception {
        LeaderInformation ownInfo = knownLeaderInformation("leader-a:6123");
        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-1").build()));
        when(s3Client.getObject(
                any(GetObjectRequest.class),
                org.mockito.ArgumentMatchers.<
                                AsyncResponseTransformer<
                                        GetObjectResponse, ResponseBytes<GetObjectResponse>>>
                        any()))
                .thenReturn(CompletableFuture.completedFuture(responseBytes(
                        createPayload(ownInfo.getLeaderAddress(), ownInfo.getLeaderSessionID(), 60000L))));
        when(s3Client.deleteObject(any(DeleteObjectRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));

        driver.publishLeaderInformation(COMPONENT_ID, ownInfo);

        driver.close();
        driver.close();

        verify(s3Client, times(1)).deleteObject(any(DeleteObjectRequest.class));
    }

    private static LeaderInformation knownLeaderInformation(String address) {
        return LeaderInformation.known(UUID.randomUUID(), address);
    }

    private static String createPayload(String address, UUID sessionId, long leaseDuration) {
        io.github.arunlakshman.flink.ha.s3.model.LeaderInformation payload =
                new io.github.arunlakshman.flink.ha.s3.model.LeaderInformation(
                        address,
                        sessionId.toString(),
                        System.currentTimeMillis(),
                        leaseDuration,
                        COMPONENT_ID,
                        CLUSTER_ID,
                        null);
        return S3Utils.encodeLeaderInformation(payload);
    }

    private static ResponseBytes<GetObjectResponse> responseBytes(String payload) {
        return ResponseBytes.fromByteArray(
                GetObjectResponse.builder().eTag("etag-stored").build(),
                payload.getBytes(StandardCharsets.UTF_8));
    }

    private static AwsServiceException awsServiceException(int statusCode) {
        return (AwsServiceException) S3Exception.builder().statusCode(statusCode).message("test-exception").build();
    }

    private static List<String> getHeaderValues(PutObjectRequest request, String headerName) {
        if (request.overrideConfiguration().isEmpty()) {
            return List.of();
        }
        return request.overrideConfiguration().get().headers().getOrDefault(headerName, List.of());
    }
}

