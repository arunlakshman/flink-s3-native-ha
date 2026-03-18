package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.config.S3HaConfiguration;
import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.runtime.leaderelection.LeaderElectionDriver;
import org.apache.flink.runtime.leaderelection.LeaderInformation;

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
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * S3-based leader election driver implementation.
 * 
 * <p>Uses S3 conditional PUT operations with ETags for atomic leader election 
 * and lease-based leadership management. This driver implements the state machine
 * described in FLIP-XXX:
 * 
 * <ul>
 *   <li>CONTENDING - Attempting to acquire leadership via conditional PUT</li>
 *   <li>LEADER - Owns the lease, periodically renewing via PUT with If-Match</li>
 *   <li>FOLLOWER - Polling for leader changes, watching for lease expiration</li>
 * </ul>
 * 
 * <p>Storage layout for leader objects:
 * <pre>
 * {bucket}/{cluster-path}/leader/{component}
 * </pre>
 * 
 * <p>Leader object content (JSON):
 * <pre>
 * {
 *   "leaderAddress": "jobmanager1.example.com:6123",
 *   "leaderSessionId": "550e8400-e29b-41d4-a716-446655440000",
 *   "leaseTimestamp": 1704067200000,
 *   "leaseDuration": 15000,
 *   "component": "resource_manager",
 *   "clusterId": "my-cluster"
 * }
 * </pre>
 */
public class S3LeaderElectionDriver implements LeaderElectionDriver {

    private static final Logger LOG = LoggerFactory.getLogger(S3LeaderElectionDriver.class);

    /** The S3 context containing client, bucket, paths, and configuration. */
    private final S3HaContext context;

    /** The listener to notify of leadership events. */
    private final LeaderElectionDriver.Listener listener;

    private final Object lifecycleLock = new Object();

    private volatile boolean closed;
    private volatile String currentComponentId;
    private volatile LeaderInformation currentLeaderInformation = LeaderInformation.empty();
    private volatile String currentLeaderEtag;

    /**
     * Creates an S3LeaderElectionDriver with pre-configured S3 context.
     *
     * @param context The S3 HA context containing client, bucket, and paths
     * @param listener The listener to notify of leadership events
     */
    public S3LeaderElectionDriver(
            S3HaContext context,
            LeaderElectionDriver.Listener listener) {
        this.context = checkNotNull(context, "S3 context");
        this.listener = checkNotNull(listener, "Listener");
        
        LOG.info("Created S3 leader election driver for path: s3://{}/{}", 
                context.getBucketName(), context.getClusterPath());
    }

    /**
     * Publishes leader information to S3.
     * 
     * <p>This is called when this instance has been granted leadership and needs
     * to publish its address to S3 for other components to discover.
     *
     * @param componentId The leader component identifier (e.g., "resource_manager")
     * @param leaderInformation The leader information to publish
     */
    @Override
    public void publishLeaderInformation(String componentId, LeaderInformation leaderInformation) {
        checkNotNull(componentId, "Component ID");
        checkNotNull(leaderInformation, "Leader information");
        if (closed) {
            return;
        }

        String key = context.getLeaderPath(componentId);
        byte[] payload = serializePayload(componentId, leaderInformation);
        PutObjectRequest request = buildPutRequest(key, currentLeaderEtag == null, currentLeaderEtag);

        try {
            PutObjectResponse response =
                    awaitFuture(context.getS3Client().putObject(request, AsyncRequestBody.fromBytes(payload)));
            this.currentComponentId = componentId;
            this.currentLeaderInformation = leaderInformation;
            this.currentLeaderEtag = response.eTag();
        } catch (AwsServiceException e) {
            if (isPreconditionFailed(e)) {
                if (currentLeaderEtag == null) {
                    try {
                        if (tryTakeoverExpiredLease(componentId, key, leaderInformation, payload)) {
                            return;
                        }
                    } catch (Exception takeoverException) {
                        reportError(takeoverException);
                        return;
                    }
                }
                clearLeadershipState();
                listener.onRevokeLeadership();
                return;
            }
            reportError(e);
        } catch (Exception e) {
            reportError(e);
        }
    }

    /**
     * Deletes leader information from S3.
     * 
     * <p>This is called when this instance is revoking its leadership.
     *
     * @param componentId The leader component identifier
     */
    @Override
    public void deleteLeaderInformation(String componentId) {
        checkNotNull(componentId, "Component ID");
        if (closed || !ownsLocalLeadershipFor(componentId)) {
            return;
        }

        String key = context.getLeaderPath(componentId);
        try {
            Optional<io.github.arunlakshman.flink.ha.s3.model.LeaderInformation> remoteInfo =
                    readRemoteLeaderInformation(key);
            if (remoteInfo.isEmpty() || !isOwnedByCurrentLeader(remoteInfo.get())) {
                return;
            }

            awaitFuture(context.getS3Client().deleteObject(buildDeleteRequest(key)));
            clearLeadershipState();
        } catch (AwsServiceException e) {
            if (isNotFound(e)) {
                clearLeadershipState();
                return;
            }
            reportError(e);
        } catch (Exception e) {
            reportError(e);
        }
    }

    /**
     * Checks if this instance currently has leadership.
     *
     * @return true if this instance is the leader
     */
    @Override
    public boolean hasLeadership() {
        if (closed || currentComponentId == null || currentLeaderInformation.isEmpty()) {
            return false;
        }

        String key = context.getLeaderPath(currentComponentId);
        try {
            Optional<io.github.arunlakshman.flink.ha.s3.model.LeaderInformation> remoteInfo =
                    readRemoteLeaderInformation(key);
            return remoteInfo.filter(this::isOwnedByCurrentLeader).filter(this::isLeaseValid).isPresent();
        } catch (AwsServiceException e) {
            if (!isNotFound(e)) {
                reportError(e);
            }
            return false;
        } catch (Exception e) {
            reportError(e);
            return false;
        }
    }

    /**
     * Closes the driver and releases resources.
     * 
     * <p>Stops lease renewal tasks and cleans up S3-related resources.
     */
    @Override
    public void close() throws Exception {
        synchronized (lifecycleLock) {
            if (closed) {
                return;
            }
            LOG.info("Closing S3 leader election driver");
            if (currentComponentId != null) {
                deleteLeaderInformation(currentComponentId);
            }
            closed = true;
            clearLeadershipState();
        }
    }

    // ------------------------------------------------------------------------
    //  Accessors for Testing
    // ------------------------------------------------------------------------

    /** Returns the S3 context. Package-private for testing. */
    S3HaContext getContext() {
        return context;
    }

    private PutObjectRequest buildPutRequest(String key, boolean createOnly, String etag) {
        PutObjectRequest.Builder requestBuilder =
                PutObjectRequest.builder()
                        .bucket(context.getBucketName())
                        .key(key);
        AwsRequestOverrideConfiguration.Builder overrideBuilder = AwsRequestOverrideConfiguration.builder();
        if (createOnly) {
            overrideBuilder.putHeader("If-None-Match", "*");
        } else if (etag != null) {
            overrideBuilder.putHeader("If-Match", etag);
        }
        return requestBuilder.overrideConfiguration(overrideBuilder.build()).build();
    }

    private DeleteObjectRequest buildDeleteRequest(String key) {
        return DeleteObjectRequest.builder()
                .bucket(context.getBucketName())
                .key(key)
                .build();
    }

    private byte[] serializePayload(String componentId, LeaderInformation leaderInformation) {
        String leaderAddress = leaderInformation.getLeaderAddress();
        java.util.UUID leaderSessionId = leaderInformation.getLeaderSessionID();
        if (leaderAddress == null || leaderSessionId == null) {
            throw new IllegalArgumentException("Leader information must include non-null address and session ID");
        }

        long leaseDuration = S3HaConfiguration.DEFAULT_LEASE_DURATION;
        io.github.arunlakshman.flink.ha.s3.model.LeaderInformation payload =
                new io.github.arunlakshman.flink.ha.s3.model.LeaderInformation(
                        leaderAddress,
                        leaderSessionId.toString(),
                        System.currentTimeMillis(),
                        leaseDuration,
                        componentId,
                        context.getClusterId(),
                        null);
        return S3Utils.encodeLeaderInformation(payload).getBytes(StandardCharsets.UTF_8);
    }

    private Optional<io.github.arunlakshman.flink.ha.s3.model.LeaderInformation> readRemoteLeaderInformation(
            String key)
            throws Exception {
        return readRemoteLeaderSnapshot(key).flatMap(snapshot -> snapshot.leaderInformation);
    }

    private Optional<RemoteLeaderSnapshot> readRemoteLeaderSnapshot(String key) throws Exception {
        ResponseBytes<GetObjectResponse> objectBytes =
                awaitFuture(
                        context.getS3Client()
                                .getObject(
                                        GetObjectRequest.builder()
                                                .bucket(context.getBucketName())
                                                .key(key)
                                                .build(),
                                        AsyncResponseTransformer.toBytes()));
        String payload = objectBytes.asUtf8String();
        Optional<io.github.arunlakshman.flink.ha.s3.model.LeaderInformation> parsed =
                S3Utils.parseLeaderInformationSafely(payload);
        return Optional.of(new RemoteLeaderSnapshot(parsed, objectBytes.response().eTag()));
    }

    private boolean tryTakeoverExpiredLease(
            String componentId,
            String key,
            LeaderInformation leaderInformation,
            byte[] payload)
            throws Exception {
        Optional<RemoteLeaderSnapshot> remoteSnapshot = readRemoteLeaderSnapshot(key);
        if (remoteSnapshot.isEmpty()) {
            return false;
        }

        RemoteLeaderSnapshot snapshot = remoteSnapshot.get();
        if (snapshot.eTag == null) {
            return false;
        }
        if (snapshot.leaderInformation.isPresent() && isLeaseValid(snapshot.leaderInformation.get())) {
            return false;
        }

        try {
            PutObjectResponse response =
                    awaitFuture(
                            context.getS3Client()
                                    .putObject(
                                            buildPutRequest(key, false, snapshot.eTag),
                                            AsyncRequestBody.fromBytes(payload)));
            this.currentComponentId = componentId;
            this.currentLeaderInformation = leaderInformation;
            this.currentLeaderEtag = response.eTag();
            return true;
        } catch (AwsServiceException e) {
            if (isPreconditionFailed(e) || isNotFound(e)) {
                return false;
            }
            throw e;
        }
    }

    private boolean isLeaseValid(io.github.arunlakshman.flink.ha.s3.model.LeaderInformation remoteInfo) {
        long leaseEnd = remoteInfo.getLeaseTimestamp() + remoteInfo.getLeaseDuration();
        return System.currentTimeMillis() <= leaseEnd;
    }

    private boolean isOwnedByCurrentLeader(io.github.arunlakshman.flink.ha.s3.model.LeaderInformation remoteInfo) {
        if (currentLeaderInformation.isEmpty()) {
            return false;
        }

        String localAddress = currentLeaderInformation.getLeaderAddress();
        java.util.UUID localSessionId = currentLeaderInformation.getLeaderSessionID();
        if (localAddress == null || localSessionId == null) {
            return false;
        }

        return localAddress.equals(remoteInfo.getLeaderAddress())
                && localSessionId.toString().equals(remoteInfo.getLeaderSessionId());
    }

    private boolean ownsLocalLeadershipFor(String componentId) {
        return currentComponentId != null
                && currentLeaderEtag != null
                && currentComponentId.equals(componentId)
                && !currentLeaderInformation.isEmpty();
    }

    private void clearLeadershipState() {
        currentComponentId = null;
        currentLeaderEtag = null;
        currentLeaderInformation = LeaderInformation.empty();
    }

    private static boolean isPreconditionFailed(AwsServiceException e) {
        return e.statusCode() == 412;
    }

    private static boolean isNotFound(AwsServiceException e) {
        return e.statusCode() == 404;
    }

    private void reportError(Throwable throwable) {
        listener.onError(throwable);
    }

    private static <T> T awaitFuture(CompletableFuture<T> future) throws Exception {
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

    private static final class RemoteLeaderSnapshot {
        private final Optional<io.github.arunlakshman.flink.ha.s3.model.LeaderInformation> leaderInformation;
        private final String eTag;

        private RemoteLeaderSnapshot(
                Optional<io.github.arunlakshman.flink.ha.s3.model.LeaderInformation> leaderInformation,
                String eTag) {
            this.leaderInformation = leaderInformation;
            this.eTag = eTag;
        }
    }
}
