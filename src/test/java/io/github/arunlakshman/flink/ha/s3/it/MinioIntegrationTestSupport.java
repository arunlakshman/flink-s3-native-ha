package io.github.arunlakshman.flink.ha.s3.it;

import io.github.arunlakshman.flink.ha.s3.config.S3HaConfiguration;
import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.testcontainers.containers.MinIOContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

@Testcontainers(disabledWithoutDocker = true)
abstract class MinioIntegrationTestSupport {

    private static final String TEST_BUCKET = "s3ha-integration-tests";
    private static final String ROOT_PREFIX = "flink-ha-it";
    private static final String REGION = "us-east-1";

    @Container
    private static final MinIOContainer MINIO =
            new MinIOContainer("minio/minio:RELEASE.2025-09-07T16-13-09Z");

    private final List<S3HaContext> contextsToClose = new ArrayList<>();
    private final Set<String> cleanupPrefixes = new LinkedHashSet<>();

    @BeforeAll
    static void ensureContainerStarted() {
        if (!MINIO.isRunning()) {
            MINIO.start();
        }
    }

    @BeforeEach
    void setUpSupportState() {
        contextsToClose.clear();
        cleanupPrefixes.clear();
    }

    @AfterEach
    void tearDownSupportState() throws Exception {
        for (S3HaContext context : contextsToClose) {
            for (String prefix : cleanupPrefixes) {
                deleteAllObjectsWithPrefix(context, prefix);
            }
        }
        for (S3HaContext context : contextsToClose) {
            context.getS3Client().close();
        }
        contextsToClose.clear();
        cleanupPrefixes.clear();
    }

    protected S3HaContext createContext() throws Exception {
        String clusterId = "cluster-" + UUID.randomUUID();
        return createContext(clusterId);
    }

    protected S3HaContext createContext(String clusterId) throws Exception {
        Configuration configuration = new Configuration();
        configuration.set(
                HighAvailabilityOptions.HA_STORAGE_PATH,
                "s3://" + TEST_BUCKET + "/" + ROOT_PREFIX);
        configuration.setString(S3HaConfiguration.S3_HA_ENDPOINT, MINIO.getS3URL());
        configuration.setString(S3HaConfiguration.S3_HA_REGION, REGION);
        configuration.setString(S3HaConfiguration.S3_HA_ACCESS_KEY, MINIO.getUserName());
        configuration.setString(S3HaConfiguration.S3_HA_SECRET_KEY, MINIO.getPassword());
        configuration.setString(S3HaConfiguration.S3_HA_PATH_STYLE, "true");

        S3HaContext context = S3HaContext.fromConfiguration(configuration, clusterId);
        createBucketIfMissing(context);
        contextsToClose.add(context);
        cleanupPrefixes.add(context.getClusterPath());
        return context;
    }

    protected String createIsolatedCounterPath(S3HaContext context, String jobSegment) {
        return context.getClusterPath() + "/jobs/" + jobSegment + "/checkpoint_id_counter";
    }

    private static void createBucketIfMissing(S3HaContext context) throws Exception {
        try {
            awaitFuture(
                    context.getS3Client()
                            .createBucket(CreateBucketRequest.builder().bucket(TEST_BUCKET).build()));
        } catch (S3Exception e) {
            if (!"BucketAlreadyOwnedByYou".equals(e.awsErrorDetails().errorCode())
                    && !"BucketAlreadyExists".equals(e.awsErrorDetails().errorCode())) {
                throw e;
            }
        }
    }

    private static void deleteAllObjectsWithPrefix(S3HaContext context, String prefix) throws Exception {
        String continuationToken = null;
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
            for (var object : response.contents()) {
                awaitFuture(
                        context.getS3Client()
                                .deleteObject(
                                        DeleteObjectRequest.builder()
                                                .bucket(context.getBucketName())
                                                .key(object.key())
                                                .build()));
            }
            continuationToken = response.nextContinuationToken();
        } while (continuationToken != null && !continuationToken.isBlank());
    }

    protected static <T> T awaitFuture(CompletableFuture<T> future) throws Exception {
        try {
            return future.get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            throw e;
        }
    }
}
