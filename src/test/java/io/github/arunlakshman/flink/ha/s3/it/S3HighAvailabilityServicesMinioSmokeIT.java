package io.github.arunlakshman.flink.ha.s3.it;

import io.github.arunlakshman.flink.ha.s3.S3HighAvailabilityServices;
import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.apache.flink.runtime.blob.BlobStoreService;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3HighAvailabilityServicesMinioSmokeIT extends MinioIntegrationTestSupport {

    @Test
    void internalCleanupRemovesClusterObjectsButLeavesUnrelatedData() throws Exception {
        S3HaContext baseContext = createContext();
        S3HaContext context = contextForServices(baseContext);
        BlobStoreService blobStoreService = Mockito.mock(BlobStoreService.class);
        Executor ioExecutor = Runnable::run;

        TestableS3HighAvailabilityServices services =
                new TestableS3HighAvailabilityServices(context, ioExecutor, blobStoreService);

        String clusterObjectOne = context.getClusterPath() + "/leader/resource_manager";
        String clusterObjectTwo = context.getClusterPath() + "/jobs/job-a/checkpoint_id_counter";
        String unrelatedPrefix = "outside/" + context.getClusterId() + "/";
        String unrelatedObject = unrelatedPrefix + "sentinel";

        putStringObject(context, clusterObjectOne, "leader");
        putStringObject(context, clusterObjectTwo, "counter");
        putStringObject(context, unrelatedObject, "outside");

        assertEquals(2, listKeysWithPrefix(context, context.getClusterPath()).size());
        assertEquals(1, listKeysWithPrefix(context, unrelatedPrefix).size());

        services.runInternalCleanup();

        assertTrue(listKeysWithPrefix(context, context.getClusterPath()).isEmpty());
        assertEquals(1, listKeysWithPrefix(context, unrelatedPrefix).size());
    }

    @Test
    void internalCleanupJobDataRemovesOnlyTargetJobPrefixes() throws Exception {
        S3HaContext baseContext = createContext();
        S3HaContext context = contextForServices(baseContext);
        BlobStoreService blobStoreService = Mockito.mock(BlobStoreService.class);
        Executor ioExecutor = Runnable::run;

        TestableS3HighAvailabilityServices services =
                new TestableS3HighAvailabilityServices(context, ioExecutor, blobStoreService);

        JobID jobId = new JobID();
        String leaderPath = context.getLeaderPath(jobId.toString());
        String jobGraphPath = context.getJobGraphPath(jobId);
        String jobPath = context.getJobPath(jobId);
        String unrelated = context.getClusterPath() + "/jobs/unrelated/checkpoint_id_counter";

        putStringObject(context, leaderPath, "leader");
        putStringObject(context, jobGraphPath, "graph");
        putStringObject(context, jobPath + "/checkpoint_id_counter", "11");
        putStringObject(context, unrelated, "keep-me");

        services.runInternalCleanupJobData(jobId);

        assertTrue(listKeysWithPrefix(context, leaderPath).isEmpty());
        assertTrue(listKeysWithPrefix(context, jobGraphPath).isEmpty());
        assertTrue(listKeysWithPrefix(context, jobPath).isEmpty());
        assertEquals(1, listKeysWithPrefix(context, unrelated).size());
    }

    @Test
    void internalCleanupIsIdempotent() throws Exception {
        S3HaContext baseContext = createContext();
        S3HaContext context = contextForServices(baseContext);
        BlobStoreService blobStoreService = Mockito.mock(BlobStoreService.class);
        Executor ioExecutor = Runnable::run;

        TestableS3HighAvailabilityServices services =
                new TestableS3HighAvailabilityServices(context, ioExecutor, blobStoreService);

        String clusterObject = context.getClusterPath() + "/leader/resource_manager";
        String unrelatedPrefix = "outside/" + context.getClusterId() + "/";
        String unrelatedObject = unrelatedPrefix + "sentinel";
        putStringObject(context, clusterObject, "leader");
        putStringObject(context, unrelatedObject, "outside");

        services.runInternalCleanup();
        services.runInternalCleanup();

        assertTrue(listKeysWithPrefix(context, context.getClusterPath()).isEmpty());
        assertEquals(1, listKeysWithPrefix(context, unrelatedPrefix).size());
    }

    @Test
    void internalCleanupJobDataIsIdempotentAndKeepsSiblingJobs() throws Exception {
        S3HaContext baseContext = createContext();
        S3HaContext context = contextForServices(baseContext);
        BlobStoreService blobStoreService = Mockito.mock(BlobStoreService.class);
        Executor ioExecutor = Runnable::run;

        TestableS3HighAvailabilityServices services =
                new TestableS3HighAvailabilityServices(context, ioExecutor, blobStoreService);

        JobID targetJob = new JobID();
        JobID siblingJob = new JobID();
        String targetLeaderPath = context.getLeaderPath(targetJob.toString());
        String targetGraphPath = context.getJobGraphPath(targetJob);
        String targetJobPath = context.getJobPath(targetJob);
        String siblingJobPath = context.getJobPath(siblingJob);

        putStringObject(context, targetLeaderPath, "target-leader");
        putStringObject(context, targetGraphPath, "target-graph");
        putStringObject(context, targetJobPath + "/checkpoint_id_counter", "7");
        putStringObject(context, siblingJobPath + "/checkpoint_id_counter", "9");

        services.runInternalCleanupJobData(targetJob);
        services.runInternalCleanupJobData(targetJob);

        assertTrue(listKeysWithPrefix(context, targetLeaderPath).isEmpty());
        assertTrue(listKeysWithPrefix(context, targetGraphPath).isEmpty());
        assertTrue(listKeysWithPrefix(context, targetJobPath).isEmpty());
        assertEquals(1, listKeysWithPrefix(context, siblingJobPath).size());
    }

    private static void putStringObject(S3HaContext context, String key, String body) throws Exception {
        awaitFuture(
                context.getS3Client()
                        .putObject(
                                PutObjectRequest.builder()
                                        .bucket(context.getBucketName())
                                        .key(key)
                                        .build(),
                                AsyncRequestBody.fromBytes(body.getBytes(StandardCharsets.UTF_8))));
    }

    private static List<String> listKeysWithPrefix(S3HaContext context, String prefix) throws Exception {
        String continuationToken = null;
        List<String> keys = new ArrayList<>();
        do {
            ListObjectsV2Response response =
                    awaitFuture(
                            context.getS3Client()
                                    .listObjectsV2(
                                            ListObjectsV2Request.builder()
                                                    .bucket(context.getBucketName())
                                                    .prefix(prefix)
                                                    .continuationToken(continuationToken)
                                                    .build()));
            response.contents().forEach(content -> keys.add(content.key()));
            continuationToken = response.nextContinuationToken();
        } while (continuationToken != null && !continuationToken.isBlank());
        return keys;
    }

    private static S3HaContext contextForServices(S3HaContext baseContext) {
        Configuration configuration = new Configuration();
        configuration.set(
                HighAvailabilityOptions.HA_STORAGE_PATH,
                "file:///tmp/flink-s3ha-it-job-results-" + UUID.randomUUID());

        return new S3HaContext(
                baseContext.getS3Client(),
                baseContext.getBucketName(),
                baseContext.getClusterPath(),
                baseContext.getClusterId(),
                configuration);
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
