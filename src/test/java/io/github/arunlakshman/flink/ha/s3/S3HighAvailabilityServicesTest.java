package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.apache.flink.runtime.blob.BlobStoreService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class S3HighAvailabilityServicesTest {

    private static final String BUCKET = "bucket-a";
    private static final String CLUSTER_PATH = "flink-ha/cluster-a";
    private static final String CLUSTER_ID = "cluster-a";

    private S3AsyncClient s3Client;
    private S3HaContext context;
    private TestableS3HighAvailabilityServices services;

    @BeforeEach
    void setUp() throws Exception {
        s3Client = mock(S3AsyncClient.class);
        context = mock(S3HaContext.class);
        BlobStoreService blobStoreService = mock(BlobStoreService.class);
        Executor ioExecutor = Runnable::run;

        Configuration configuration = new Configuration();
        configuration.set(HighAvailabilityOptions.HA_STORAGE_PATH, "file:///tmp/flink-ha-tests");

        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn(BUCKET);
        when(context.getClusterPath()).thenReturn(CLUSTER_PATH);
        when(context.getClusterId()).thenReturn(CLUSTER_ID);
        when(context.getConfiguration()).thenReturn(configuration);

        services = new TestableS3HighAvailabilityServices(context, ioExecutor, blobStoreService);
    }

    @Test
    void internalCleanup_deletesAllObjectsUnderClusterPrefix_andHandlesPagination() throws Exception {
        when(s3Client.listObjectsV2(any(ListObjectsV2Request.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        listResponse(
                                List.of(
                                        CLUSTER_PATH + "/leader/resource_manager",
                                        CLUSTER_PATH + "/jobs/job-a/checkpoint_id_counter"),
                                true,
                                "token-1")))
                .thenReturn(CompletableFuture.completedFuture(
                        listResponse(
                                List.of(CLUSTER_PATH + "/jobs/job-a/checkpoints/1"),
                                false,
                                null)));
        when(s3Client.deleteObject(any(DeleteObjectRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));

        services.runInternalCleanup();

        verify(s3Client, times(3)).deleteObject(any(DeleteObjectRequest.class));
        verify(s3Client).deleteObject(anyKey(CLUSTER_PATH + "/leader/resource_manager"));
        verify(s3Client).deleteObject(anyKey(CLUSTER_PATH + "/jobs/job-a/checkpoint_id_counter"));
        verify(s3Client).deleteObject(anyKey(CLUSTER_PATH + "/jobs/job-a/checkpoints/1"));
    }

    @Test
    void internalCleanupJobData_deletesOnlyJobSpecificPrefixes() throws Exception {
        JobID jobId = new JobID();
        String leaderPath = CLUSTER_PATH + "/leader/" + jobId;
        String jobGraphPath = CLUSTER_PATH + "/jobgraphs/" + jobId;
        String jobPath = CLUSTER_PATH + "/jobs/" + jobId;

        when(context.getLeaderPath(jobId.toString())).thenReturn(leaderPath);
        when(context.getJobGraphPath(jobId)).thenReturn(jobGraphPath);
        when(context.getJobPath(jobId)).thenReturn(jobPath);

        when(s3Client.listObjectsV2(any(ListObjectsV2Request.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        listResponse(List.of(leaderPath), false, null)))
                .thenReturn(CompletableFuture.completedFuture(
                        listResponse(List.of(jobGraphPath), false, null)))
                .thenReturn(CompletableFuture.completedFuture(
                        listResponse(
                                List.of(
                                        jobPath + "/checkpoint_id_counter",
                                        jobPath + "/checkpoints/1"),
                                false,
                                null)));
        when(s3Client.deleteObject(any(DeleteObjectRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));

        services.runInternalCleanupJobData(jobId);

        verify(s3Client, times(4)).deleteObject(any(DeleteObjectRequest.class));
        verify(s3Client).deleteObject(anyKey(leaderPath));
        verify(s3Client).deleteObject(anyKey(jobGraphPath));
        verify(s3Client).deleteObject(anyKey(jobPath + "/checkpoint_id_counter"));
        verify(s3Client).deleteObject(anyKey(jobPath + "/checkpoints/1"));
    }

    @Test
    void internalCleanupJobData_isNoopWhenNoObjectsExist() throws Exception {
        JobID jobId = new JobID();
        String leaderPath = CLUSTER_PATH + "/leader/" + jobId;
        String jobGraphPath = CLUSTER_PATH + "/jobgraphs/" + jobId;
        String jobPath = CLUSTER_PATH + "/jobs/" + jobId;

        when(context.getLeaderPath(jobId.toString())).thenReturn(leaderPath);
        when(context.getJobGraphPath(jobId)).thenReturn(jobGraphPath);
        when(context.getJobPath(jobId)).thenReturn(jobPath);

        when(s3Client.listObjectsV2(any(ListObjectsV2Request.class)))
                .thenReturn(CompletableFuture.completedFuture(listResponse(List.of(), false, null)))
                .thenReturn(CompletableFuture.completedFuture(listResponse(List.of(), false, null)))
                .thenReturn(CompletableFuture.completedFuture(listResponse(List.of(), false, null)));

        services.runInternalCleanupJobData(jobId);

        verify(s3Client, never()).deleteObject(any(DeleteObjectRequest.class));
    }

    private static ListObjectsV2Response listResponse(
            List<String> keys,
            boolean truncated,
            String nextToken) {
        return ListObjectsV2Response.builder()
                .contents(keys.stream().map(key -> S3Object.builder().key(key).build()).toList())
                .isTruncated(truncated)
                .nextContinuationToken(nextToken)
                .build();
    }

    private static DeleteObjectRequest anyKey(String key) {
        return org.mockito.ArgumentMatchers.argThat(request -> request.key().equals(key));
    }

    private static final class TestableS3HighAvailabilityServices extends S3HighAvailabilityServices {
        private TestableS3HighAvailabilityServices(
                S3HaContext context,
                Executor ioExecutor,
                BlobStoreService blobStoreService) throws Exception {
            super(context, ioExecutor, blobStoreService);
        }

        private void runInternalCleanup() throws Exception {
            super.internalCleanup();
        }

        private void runInternalCleanupJobData(JobID jobId) throws Exception {
            super.internalCleanupJobData(jobId);
        }
    }
}
