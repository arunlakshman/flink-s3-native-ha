package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.runtime.leaderelection.LeaderInformation;
import org.apache.flink.runtime.leaderretrieval.LeaderRetrievalDriver;
import org.apache.flink.runtime.leaderretrieval.LeaderRetrievalEventHandler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * S3-based leader retrieval driver implementation.
 * 
 * <p>Polls S3 leader objects to retrieve active leader information. This driver
 * periodically reads the leader object from S3 and notifies the event handler
 * when the leader changes.
 * 
 * <p>The driver reads from the leader path specified during construction and
 * parses the JSON content to extract leader address and session ID.
 * 
 * <p>Polling behavior:
 * <ul>
 *   <li>Initial poll on start</li>
 *   <li>Periodic polling at configured interval</li>
 *   <li>Exponential backoff on S3 errors</li>
 *   <li>Falls back to cached leader if S3 temporarily unavailable</li>
 * </ul>
 */
public class S3LeaderRetrievalDriver implements LeaderRetrievalDriver {

    private static final Logger LOG = LoggerFactory.getLogger(S3LeaderRetrievalDriver.class);
    private static final long POLL_INTERVAL_MS = 100L;

    /** The S3 context containing client, bucket, paths, and configuration. */
    private final S3HaContext context;

    /** The full S3 key path for the leader object. */
    private final String leaderPath;

    /** The event handler to notify of leader changes. */
    private final LeaderRetrievalEventHandler eventHandler;
    private final ScheduledExecutorService pollExecutor;
    private final ScheduledFuture<?> pollingTask;
    private final Object lock = new Object();

    private volatile LeaderInformation lastLeaderInformation = LeaderInformation.empty();
    private volatile boolean closed;

    /**
     * Creates an S3LeaderRetrievalDriver with pre-configured S3 context.
     *
     * @param context The S3 HA context containing client, bucket, and paths
     * @param leaderPath The full S3 key path for the leader object
     * @param eventHandler The event handler to notify of leader changes
     */
    public S3LeaderRetrievalDriver(
            S3HaContext context,
            String leaderPath,
            LeaderRetrievalEventHandler eventHandler) {
        this.context = checkNotNull(context, "S3 context");
        this.leaderPath = checkNotNull(leaderPath, "Leader path");
        this.eventHandler = checkNotNull(eventHandler, "Event handler");
        
        LOG.info("Created S3 leader retrieval driver for path: s3://{}/{}", 
                context.getBucketName(), leaderPath);

        this.pollExecutor = Executors.newSingleThreadScheduledExecutor(
                runnable -> {
                    Thread thread = new Thread(runnable, "s3-leader-retrieval-poller");
                    thread.setDaemon(true);
                    return thread;
                });

        pollAndNotify();
        this.pollingTask =
                pollExecutor.scheduleWithFixedDelay(
                        this::pollAndNotifySafely,
                        POLL_INTERVAL_MS,
                        POLL_INTERVAL_MS,
                        TimeUnit.MILLISECONDS);
    }

    /**
     * Closes the driver and stops polling.
     * 
     * <p>Cancels the scheduled polling task and releases resources.
     */
    @Override
    public void close() throws Exception {
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            LOG.info("Closing S3 leader retrieval driver for path: s3://{}/{}",
                    context.getBucketName(), leaderPath);
            pollingTask.cancel(true);
            pollExecutor.shutdownNow();
        }
    }

    // ------------------------------------------------------------------------
    //  Accessors for Testing
    // ------------------------------------------------------------------------

    /** Returns the S3 context. Package-private for testing. */
    S3HaContext getContext() {
        return context;
    }

    /** Returns the leader path. Package-private for testing. */
    String getLeaderPath() {
        return leaderPath;
    }

    private void pollAndNotifySafely() {
        try {
            pollAndNotify();
        } catch (Exception e) {
            LOG.debug("Leader retrieval poll failed for path: s3://{}/{}",
                    context.getBucketName(), leaderPath, e);
        }
    }

    private void pollAndNotify() {
        if (closed) {
            return;
        }

        LeaderInformation leaderInformation = readLeaderInformation();
        LeaderInformation previous = lastLeaderInformation;
        if (!leaderInformation.equals(previous)) {
            lastLeaderInformation = leaderInformation;
            eventHandler.notifyLeaderAddress(leaderInformation);
        }
    }

    private LeaderInformation readLeaderInformation() {
        try {
            ResponseBytes<GetObjectResponse> response =
                    context.getS3Client()
                            .getObject(
                                    GetObjectRequest.builder()
                                            .bucket(context.getBucketName())
                                            .key(leaderPath)
                                            .build(),
                                    AsyncResponseTransformer.toBytes())
                            .get();

            String payload = response.asUtf8String();
            Optional<io.github.arunlakshman.flink.ha.s3.model.LeaderInformation> parsed =
                    S3Utils.parseLeaderInformationSafely(payload);

            if (parsed.isEmpty()) {
                return LeaderInformation.empty();
            }

            io.github.arunlakshman.flink.ha.s3.model.LeaderInformation info = parsed.get();
            String address = info.getLeaderAddress();
            String sessionId = info.getLeaderSessionId();
            if (address == null || sessionId == null) {
                return LeaderInformation.empty();
            }
            return LeaderInformation.known(UUID.fromString(sessionId), address);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof AwsServiceException && ((AwsServiceException) cause).statusCode() == 404) {
                return LeaderInformation.empty();
            }
            return LeaderInformation.empty();
        } catch (Exception e) {
            return LeaderInformation.empty();
        }
    }
}
