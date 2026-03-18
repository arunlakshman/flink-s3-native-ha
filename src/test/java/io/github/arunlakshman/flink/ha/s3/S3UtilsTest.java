package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.model.LeaderInformation;
import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.apache.flink.core.execution.RecoveryClaimMode;
import org.apache.flink.runtime.checkpoint.CompletedCheckpointStore;
import org.apache.flink.runtime.jobmanager.ExecutionPlanStore;
import org.apache.flink.runtime.state.SharedStateRegistry;
import org.apache.flink.runtime.state.SharedStateRegistryFactory;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class S3UtilsTest {

    @Test
    void encodeAndParseLeaderInformationRoundTrip() {
        LeaderInformation leaderInfo =
                new LeaderInformation(
                        "jm-1:6123",
                        "550e8400-e29b-41d4-a716-446655440000",
                        1704067200000L,
                        15000L,
                        "resource_manager",
                        "cluster-a",
                        "cGF5bG9hZA==");

        String json = S3Utils.encodeLeaderInformation(leaderInfo);
        LeaderInformation decoded = S3Utils.parseLeaderInformation(json);

        assertEquals(leaderInfo.getLeaderAddress(), decoded.getLeaderAddress());
        assertEquals(leaderInfo.getLeaderSessionId(), decoded.getLeaderSessionId());
        assertEquals(leaderInfo.getLeaseTimestamp(), decoded.getLeaseTimestamp());
        assertEquals(leaderInfo.getLeaseDuration(), decoded.getLeaseDuration());
        assertEquals(leaderInfo.getComponent(), decoded.getComponent());
        assertEquals(leaderInfo.getClusterId(), decoded.getClusterId());
        assertEquals(leaderInfo.getData(), decoded.getData());
    }

    @Test
    void parseLeaderInformationThrowsForInvalidJson() {
        assertThrows(IllegalArgumentException.class, () -> S3Utils.parseLeaderInformation("{invalid-json"));
        assertThrows(IllegalArgumentException.class, () -> S3Utils.parseLeaderInformation("   "));
        assertThrows(IllegalArgumentException.class, () -> S3Utils.parseLeaderInformation(null));
    }

    @Test
    void parseLeaderInformationSafelyReturnsEmptyForMalformedInput() {
        Optional<LeaderInformation> result = S3Utils.parseLeaderInformationSafely("{invalid-json");
        assertTrue(result.isEmpty());
    }

    @Test
    void encodeLeaderInformationThrowsOnNullInput() {
        assertThrows(IllegalArgumentException.class, () -> S3Utils.encodeLeaderInformation(null));
    }

    @Test
    void createCompletedCheckpointStoreReturnsNonNullForValidInputs() throws Exception {
        S3AsyncClient s3Client = mock(S3AsyncClient.class);
        when(s3Client.listObjectsV2(any(ListObjectsV2Request.class)))
                .thenReturn(
                        CompletableFuture.completedFuture(
                                ListObjectsV2Response.builder().contents(List.of()).build()));

        S3HaContext context = createMockContext(s3Client, haFileConfiguration());
        SharedStateRegistryFactory sharedStateRegistryFactory =
                (executor, checkpoints, recoveryClaimMode) -> mock(SharedStateRegistry.class);

        CompletedCheckpointStore checkpointStore =
                S3Utils.createCompletedCheckpointStore(
                        context,
                        new JobID(),
                        1,
                        sharedStateRegistryFactory,
                        Runnable::run,
                        RecoveryClaimMode.DEFAULT);

        assertNotNull(checkpointStore);
    }

    @Test
    void createExecutionPlanStoreReturnsNonNullForValidContext() throws Exception {
        S3AsyncClient s3Client = mock(S3AsyncClient.class);
        S3HaContext context = createMockContext(s3Client, haFileConfiguration());

        ExecutionPlanStore executionPlanStore = S3Utils.createExecutionPlanStore(context);

        assertNotNull(executionPlanStore);
    }

    private static S3HaContext createMockContext(S3AsyncClient s3Client, Configuration configuration) {
        S3HaContext context = mock(S3HaContext.class);
        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn("bucket-a");
        when(context.getConfiguration()).thenReturn(configuration);
        when(context.getCheckpointPath(any(JobID.class)))
                .thenAnswer(invocation -> "flink-ha/cluster-a/jobs/" + invocation.getArgument(0) + "/checkpoints/");
        when(context.getJobGraphsBasePath()).thenReturn("flink-ha/cluster-a/jobgraphs/");
        return context;
    }

    private static Configuration haFileConfiguration() {
        Configuration configuration = new Configuration();
        configuration.set(
                HighAvailabilityOptions.HA_STORAGE_PATH,
                "file:///tmp/flink-s3ha-utils-test-" + UUID.randomUUID());
        return configuration;
    }
}
