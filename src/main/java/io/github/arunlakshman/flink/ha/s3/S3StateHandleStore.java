package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;
import io.github.arunlakshman.flink.ha.s3.model.StringResourceVersion;
import io.github.arunlakshman.flink.ha.s3.config.S3HaConfiguration;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.persistence.RetrievableStateStorageHelper;
import org.apache.flink.runtime.persistence.StateHandleStore;
import org.apache.flink.runtime.state.RetrievableStateHandle;
import org.apache.flink.util.Preconditions;

import java.io.Serializable;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Collection;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Object;

/**
 * S3-based implementation of {@link StateHandleStore}.
 *
 * <p>This class is the S3 equivalent of {@code ZooKeeperStateHandleStore}. It provides a mechanism
 * to store state handles (pointers to actual data) in S3, using S3 objects to represent the
 * "nodes" that ZooKeeper would manage.
 *
 * <p><h3>Design Principles (from FLIP-XXX)</h3>
 *
 * <ul>
 *   <li><b>ETag-Based Atomicity:</b> Instead of ZooKeeper's integer node versions, this
 *       implementation uses S3 ETags (opaque string tokens) for optimistic concurrency control.
 *       Conditional PUT operations ({@code If-Match} and {@code If-None-Match}) are used to
 *       ensure atomic updates and prevent split-brain scenarios.
 *   <li><b>Lease-Based Locking:</b> Since S3 does not support ephemeral nodes, locking is
 *       implemented via "lock objects" with an explicit lease duration. A lock is considered
 *       valid if its lease has not expired based on the current system time.
 *   <li><b>Strong Consistency:</b> Leverages S3's strong read-after-write consistency for all
 *       metadata operations.
 * </ul>
 *
 * <p><h3>Comparison with ZooKeeper (FLIP Appendix A)</h3>
 *
 * <pre>
 * ZooKeeper Primitive          | S3 Equivalent Implementation
 * -----------------------------|--------------------------------------------------
 * create(path, EPHEMERAL)      | PUT object with 'If-None-Match: "*"'
 * setData(path, version)       | PUT object with 'If-Match: "{ETag}"'
 * getData(path)                | GET object (returns content + current ETag)
 * delete(path)                 | DELETE object
 * getChildren(path)            | LIST objects with prefix
 * Ephemeral node auto-delete   | Follower takeover of expired leases
 * </pre>
 *
 * <p><h3>Storage Layout (FLIP Appendix C)</h3>
 *
 * <pre>
 * {cluster-id}/
 * ├── statehandles/
 * │   └── {path}/
 * │       ├── data             # Contains serialized RetrievableStateHandle
 * │       └── locks/
 * │           └── {instance}   # Lock object with lease (timestamp + duration)
 * </pre>
 *
 * @param <T> Type of state being stored.
 * @see <a href="FLIP-XXX-S3-HA-for-Flink.md">FLIP-XXX: S3 High Availability for Flink</a>
 */
public class S3StateHandleStore<T extends Serializable>
        implements StateHandleStore<T, StringResourceVersion> {

    /** The S3 context containing client, bucket, paths, and configuration. */
    private final S3HaContext context;

    /** The base path (prefix) for this store's state handles. */
    private final String basePath;

    /** The storage helper to persist the actual state before storing the handle in S3. */
    private final RetrievableStateStorageHelper<T> storage;

    /** Unique identifier for this store instance (used for locking). */
    private final String lockNodeId;

    /**
     * Creates a {@link S3StateHandleStore}.
     *
     * @param context The S3 HA context containing client, bucket, and paths
     * @param basePath The base path (prefix) for this store's state handles
     * @param storage The storage helper to persist the actual state before storing the handle in S3
     */
    public S3StateHandleStore(
            S3HaContext context,
            String basePath,
            RetrievableStateStorageHelper<T> storage) {
        this.context = Preconditions.checkNotNull(context, "S3 context");
        this.basePath = Preconditions.checkNotNull(basePath, "Base path");
        this.storage = Preconditions.checkNotNull(storage, "State storage");
        this.lockNodeId = java.util.UUID.randomUUID().toString();
    }

    // ------------------------------------------------------------------------
    //  StateHandleStore Interface Methods (TODO Stubs)
    // ------------------------------------------------------------------------

    @Override
    public RetrievableStateHandle<T> addAndLock(String path, T state) throws Exception {
        RetrievableStateHandle<T> stateHandle = storage.store(state);
        byte[] payload = serializeObject(stateHandle);

        awaitPutObject(buildPutRequest(getS3Key(path), null, true), payload);
        awaitFuture(acquireLock(path));
        return stateHandle;
    }

    @Override
    public void replace(String path, StringResourceVersion version, T state) throws Exception {
        Preconditions.checkNotNull(version, "Resource version");

        RetrievableStateHandle<T> stateHandle = storage.store(state);
        byte[] payload = serializeObject(stateHandle);

        awaitPutObject(buildPutRequest(getS3Key(path), version.getEtag(), false), payload);
    }

    @Override
    public RetrievableStateHandle<T> getAndLock(String path) throws Exception {
        byte[] payload = readObjectBytes(getS3Key(path));

        RetrievableStateHandle<T> stateHandle = deserializeHandle(payload);
        awaitFuture(acquireLock(path));
        return stateHandle;
    }

    @Override
    public List<Tuple2<RetrievableStateHandle<T>, String>> getAllAndLock() throws Exception {
        String prefix = basePath + "/statehandles/";
        List<Tuple2<RetrievableStateHandle<T>, String>> result = new ArrayList<>();

        for (S3Object s3Object : listObjects(prefix)) {
            String logicalPath = getLogicalPathFromDataKey(s3Object.key(), prefix);
            if (logicalPath == null) {
                continue;
            }

            byte[] payload = readObjectBytes(getS3Key(logicalPath));
            RetrievableStateHandle<T> stateHandle = deserializeHandle(payload);
            awaitFuture(acquireLock(logicalPath));
            result.add(Tuple2.of(stateHandle, logicalPath));
        }

        return result;
    }

    @Override
    public boolean releaseAndTryRemove(String path) throws Exception {
        release(path);

        String ownLockKey = getInstanceLockKey(path);
        for (S3Object lockObject : listObjects(getLockPath(path))) {
            String key = lockObject.key();
            if (key == null || key.equals(ownLockKey)) {
                continue;
            }

            if (isValidLock(key)) {
                return false;
            }
        }

        awaitDeleteObject(buildDeleteRequest(getS3Key(path)));
        return true;
    }

    @Override
    public void release(String path) throws Exception {
        awaitDeleteObject(buildDeleteRequest(getInstanceLockKey(path)));
    }

    @Override
    public void releaseAll() throws Exception {
        String statehandlesPrefix = basePath + "/statehandles/";
        for (S3Object s3Object : listObjects(statehandlesPrefix)) {
            String key = s3Object.key();
            if (isOwnedLockKey(key)) {
                awaitDeleteObject(buildDeleteRequest(key));
            }
        }
    }

    @Override
    public void clearEntries() throws Exception {
        deleteAllObjectsWithPrefix(basePath + "/statehandles/");
    }

    @Override
    public Collection<String> getAllHandles() throws Exception {
        String prefix = basePath + "/statehandles/";
        List<String> handles = new ArrayList<>();

        for (S3Object s3Object : listObjects(prefix)) {
            String key = s3Object.key();
            if (key == null || !key.startsWith(prefix) || !key.endsWith("/data")) {
                continue;
            }

            String relative = key.substring(prefix.length(), key.length() - "/data".length());
            if (!relative.isEmpty()) {
                handles.add(relative);
            }
        }

        return handles;
    }

    @Override
    public StringResourceVersion exists(String path) throws Exception {
        try {
            String eTag =
                    context.getS3Client()
                            .headObject(
                                    HeadObjectRequest.builder()
                                            .bucket(context.getBucketName())
                                            .key(getS3Key(path))
                                            .build())
                            .get()
                            .eTag();
            return StringResourceVersion.valueOf(eTag);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof AwsServiceException
                    && ((AwsServiceException) cause).statusCode() == 404) {
                return StringResourceVersion.NOT_EXISTING;
            }
            throw unwrapExecutionException(e);
        }
    }

    // ------------------------------------------------------------------------
    //  S3 Helper Methods (Internal)
    // ------------------------------------------------------------------------

    private String getS3Key(String path) {
        return basePath + "/statehandles/" + path + "/data";
    }

    private String getLockPath(String path) {
        return basePath + "/statehandles/" + path + "/locks/";
    }

    private String getInstanceLockKey(String path) {
        return getLockPath(path) + lockNodeId;
    }

    private CompletableFuture<Void> acquireLock(String path) {
        long leaseTimestamp = System.currentTimeMillis();
        long leaseDuration = S3HaConfiguration.DEFAULT_LEASE_DURATION;
        byte[] payload = (leaseTimestamp + "," + leaseDuration).getBytes(java.nio.charset.StandardCharsets.UTF_8);

        return context.getS3Client()
                .putObject(
                        buildPutRequest(getInstanceLockKey(path), null, true),
                        AsyncRequestBody.fromBytes(payload))
                .thenApply(response -> null);
    }

    private boolean isLockExpired(long leaseTimestamp, long leaseDuration) {
        return System.currentTimeMillis() > (leaseTimestamp + leaseDuration);
    }

    // ------------------------------------------------------------------------
    //  Accessors for Testing
    // ------------------------------------------------------------------------

    /** Returns the S3 context. Package-private for testing. */
    S3HaContext getContext() {
        return context;
    }

    /** Returns the base path. Package-private for testing. */
    String getBasePath() {
        return basePath;
    }

    private PutObjectRequest buildPutRequest(String key, String etag, boolean createOnly) {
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

    private void awaitPutObject(PutObjectRequest request, byte[] payload) throws Exception {
        awaitFuture(context.getS3Client().putObject(request, AsyncRequestBody.fromBytes(payload)));
    }

    private void awaitDeleteObject(DeleteObjectRequest request) throws Exception {
        awaitFuture(context.getS3Client().deleteObject(request));
    }

    private byte[] readObjectBytes(String key) throws Exception {
        return awaitFuture(
                        context.getS3Client()
                                .getObject(
                                        GetObjectRequest.builder()
                                                .bucket(context.getBucketName())
                                                .key(key)
                                                .build(),
                                        AsyncResponseTransformer.toBytes()))
                .asByteArray();
    }

    private String readObjectAsString(String key) throws Exception {
        return new String(readObjectBytes(key), java.nio.charset.StandardCharsets.UTF_8);
    }

    private List<S3Object> listObjects(String prefix) throws Exception {
        List<S3Object> objects = new ArrayList<>();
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

            if (response.contents() != null) {
                objects.addAll(response.contents());
            }
            continuationToken = response.nextContinuationToken();
        } while (continuationToken != null && !continuationToken.isEmpty());

        return objects;
    }

    private boolean isValidLock(String lockKey) throws Exception {
        try {
            String[] tokens = readObjectAsString(lockKey).trim().split(",");
            if (tokens.length != 2) {
                return false;
            }

            long leaseTimestamp = Long.parseLong(tokens[0]);
            long leaseDuration = Long.parseLong(tokens[1]);
            return !isLockExpired(leaseTimestamp, leaseDuration);
        } catch (AwsServiceException e) {
            if (e.statusCode() == 404) {
                return false;
            }
            throw e;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private String getLogicalPathFromDataKey(String key, String prefix) {
        if (key == null || !key.startsWith(prefix) || !key.endsWith("/data")) {
            return null;
        }

        String logicalPath = key.substring(prefix.length(), key.length() - "/data".length());
        return logicalPath.isEmpty() ? null : logicalPath;
    }

    private boolean isOwnedLockKey(String key) {
        return key != null && key.contains("/locks/") && key.endsWith("/" + lockNodeId);
    }

    private void deleteAllObjectsWithPrefix(String prefix) throws Exception {
        for (S3Object s3Object : listObjects(prefix)) {
            String key = s3Object.key();
            if (key != null) {
                awaitDeleteObject(buildDeleteRequest(key));
            }
        }
    }

    private static <R> R awaitFuture(CompletableFuture<R> future) throws Exception {
        try {
            return future.get();
        } catch (ExecutionException e) {
            throw unwrapExecutionException(e);
        }
    }

    private static Exception unwrapExecutionException(ExecutionException e) {
        Throwable cause = e.getCause();
        if (cause instanceof AwsServiceException) {
            return (AwsServiceException) cause;
        }
        return e;
    }

    private static byte[] serializeObject(Serializable value) throws Exception {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
                ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(value);
            oos.flush();
            return baos.toByteArray();
        }
    }

    @SuppressWarnings("unchecked")
    private RetrievableStateHandle<T> deserializeHandle(byte[] payload) throws Exception {
        try (ByteArrayInputStream bais = new ByteArrayInputStream(payload);
                ObjectInputStream ois = new ObjectInputStream(bais)) {
            return (RetrievableStateHandle<T>) ois.readObject();
        }
    }
}
