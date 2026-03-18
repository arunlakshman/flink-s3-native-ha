package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.runtime.checkpoint.CheckpointIDCounter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * S3-based checkpoint ID counter implementation.
 * 
 * <p>Uses S3 conditional PUT operations (If-Match: ETag) for atomic get-and-increment.
 * The counter value is stored as a simple text file in S3.
 * 
 * <p>Atomic increment algorithm (optimistic concurrency control):
 * <pre>
 * 1. GET counter object → parse value + ETag
 * 2. PUT (value + 1) with If-Match: ETag
 *    - 200 OK → return old value (success)
 *    - 412 Conflict → retry with backoff
 * </pre>
 * 
 * <p>Storage path:
 * <pre>
 * {bucket}/{cluster-path}/jobs/{job-id}/checkpoint_id_counter
 * </pre>
 */
public class S3CheckpointIdCounter implements CheckpointIDCounter {

    private static final Logger LOG = LoggerFactory.getLogger(S3CheckpointIdCounter.class);
    private static final int MAX_CAS_RETRIES = 10;
    private static final long RETRY_BACKOFF_MS = 25L;

    /** The S3 context containing client, bucket, paths, and configuration. */
    private final S3HaContext context;

    /** The full S3 key path for the counter object. */
    private final String counterPath;

    /** Current counter value (cached). */
    private volatile long currentCount = 0;

    /**
     * Creates an S3CheckpointIdCounter with pre-configured S3 context.
     *
     * @param context The S3 HA context containing client, bucket, and paths
     * @param counterPath The full S3 key path for the counter object
     */
    public S3CheckpointIdCounter(
            S3HaContext context,
            String counterPath) {
        this.context = checkNotNull(context, "S3 context");
        this.counterPath = checkNotNull(counterPath, "Counter path");
        
        LOG.info("Created S3 checkpoint ID counter at: s3://{}/{}", 
                context.getBucketName(), counterPath);
    }

    /**
     * Starts the counter by loading the current value from S3.
     */
    @Override
    public void start() throws Exception {
        try {
            CounterSnapshot snapshot = readCounterSnapshot();
            currentCount = snapshot.counterValue;
        } catch (AwsServiceException e) {
            if (e.statusCode() != 404) {
                throw e;
            }

            // Counter does not exist yet. Initialize it to zero.
            try {
                writeCounterValue(0L, null, true);
            } catch (AwsServiceException initException) {
                if (initException.statusCode() != 412) {
                    throw initException;
                }
                // Another process initialized concurrently. Fall through and re-read.
            }

            CounterSnapshot snapshot = readCounterSnapshot();
            currentCount = snapshot.counterValue;
        }

        LOG.debug("Started S3 checkpoint ID counter at {} with value {}", counterPath, currentCount);
    }

    /**
     * Atomically gets and increments the counter.
     * 
     * <p>Uses S3 conditional PUT with ETag for atomic increment.
     *
     * @return The current counter value before increment
     */
    @Override
    public long getAndIncrement() throws Exception {
        for (int attempt = 1; attempt <= MAX_CAS_RETRIES; attempt++) {
            CounterSnapshot snapshot = readCounterSnapshot();
            long nextValue = snapshot.counterValue + 1;

            try {
                writeCounterValue(nextValue, snapshot.eTag, false);
                currentCount = nextValue;
                return snapshot.counterValue;
            } catch (AwsServiceException e) {
                if (e.statusCode() != 412 || attempt == MAX_CAS_RETRIES) {
                    throw e;
                }

                Thread.sleep(RETRY_BACKOFF_MS * attempt);
            }
        }

        throw new IllegalStateException("Unreachable: CAS loop should have returned or thrown");
    }

    /**
     * Gets the current counter value.
     *
     * @return The current counter value
     */
    @Override
    public long get() {
        return currentCount;
    }

    /**
     * Sets the counter to a specific value.
     * 
     * <p>This is typically called during recovery to set the counter
     * to the last known checkpoint ID.
     *
     * @param newCount The new counter value
     */
    @Override
    public void setCount(long newCount) throws Exception {
        try {
            CounterSnapshot snapshot = readCounterSnapshot();
            writeCounterValue(newCount, snapshot.eTag, false);
        } catch (AwsServiceException e) {
            if (e.statusCode() == 404) {
                writeCounterValue(newCount, null, true);
            } else {
                throw e;
            }
        }

        currentCount = newCount;
    }

    /**
     * Shuts down the counter.
     * 
     * <p>If the job completed successfully, the counter object may be deleted.
     *
     * @param jobStatus The final job status
     * @return A future that completes when shutdown is done
     */
    @Override
    public CompletableFuture<Void> shutdown(JobStatus jobStatus) {
        LOG.info("Shutting down S3 checkpoint ID counter with status: {}", jobStatus);

        if (jobStatus != JobStatus.FINISHED) {
            return CompletableFuture.completedFuture(null);
        }

        DeleteObjectRequest request =
                DeleteObjectRequest.builder()
                        .bucket(context.getBucketName())
                        .key(counterPath)
                        .build();

        return context.getS3Client()
                .deleteObject(request)
                .handle(
                        (response, throwable) -> {
                            if (throwable == null) {
                                return null;
                            }

                            Throwable cause =
                                    throwable instanceof CompletionException
                                            ? throwable.getCause()
                                            : throwable;

                            if (cause instanceof AwsServiceException
                                    && ((AwsServiceException) cause).statusCode() == 404) {
                                return null;
                            }

                            throw new CompletionException(cause);
                        });
    }

    private CounterSnapshot readCounterSnapshot() throws Exception {
        final ResponseBytes<GetObjectResponse> response;
        try {
            response =
                    context.getS3Client()
                            .getObject(
                                    GetObjectRequest.builder()
                                            .bucket(context.getBucketName())
                                            .key(counterPath)
                                            .build(),
                                    AsyncResponseTransformer.toBytes())
                            .get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof AwsServiceException) {
                throw (AwsServiceException) cause;
            }
            throw e;
        }

        String body = response.asString(StandardCharsets.UTF_8).trim();
        long value = Long.parseLong(body);
        return new CounterSnapshot(value, response.response().eTag());
    }

    private void writeCounterValue(long value, String eTag, boolean createOnly) throws Exception {
        PutObjectRequest.Builder requestBuilder =
                PutObjectRequest.builder()
                        .bucket(context.getBucketName())
                        .key(counterPath);

        AwsRequestOverrideConfiguration.Builder overrideBuilder = AwsRequestOverrideConfiguration.builder();
        if (createOnly) {
            overrideBuilder.putHeader("If-None-Match", "*");
        } else if (eTag != null) {
            overrideBuilder.putHeader("If-Match", eTag);
        }
        requestBuilder.overrideConfiguration(overrideBuilder.build());

        try {
            context.getS3Client()
                    .putObject(
                            requestBuilder.build(),
                            AsyncRequestBody.fromString(String.valueOf(value), StandardCharsets.UTF_8))
                    .get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof AwsServiceException) {
                throw (AwsServiceException) cause;
            }
            throw e;
        }
    }

    private static final class CounterSnapshot {
        private final long counterValue;
        private final String eTag;

        private CounterSnapshot(long counterValue, String eTag) {
            this.counterValue = counterValue;
            this.eTag = eTag;
        }
    }

    // ------------------------------------------------------------------------
    //  Accessors for Testing
    // ------------------------------------------------------------------------

    /** Returns the S3 context. Package-private for testing. */
    S3HaContext getContext() {
        return context;
    }

    /** Returns the counter path. Package-private for testing. */
    String getCounterPath() {
        return counterPath;
    }
}
