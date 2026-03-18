package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.model.S3HaConstants;
import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.blob.BlobStoreService;
import org.apache.flink.runtime.checkpoint.CheckpointRecoveryFactory;
import org.apache.flink.runtime.highavailability.AbstractHaServices;
import org.apache.flink.runtime.highavailability.FileSystemJobResultStore;
import org.apache.flink.runtime.highavailability.JobResultStore;
import org.apache.flink.runtime.jobmanager.ExecutionPlanStore;
import org.apache.flink.runtime.leaderelection.LeaderElectionDriverFactory;
import org.apache.flink.runtime.leaderretrieval.LeaderRetrievalService;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * S3-based implementation of HighAvailabilityServices.
 * 
 * <p>Extends {@link AbstractHaServices} to provide leader election, leader retrieval, 
 * job graph storage, and checkpoint recovery using S3 as the coordination backend.
 * 
 * <p>Storage layout (as defined in FLIP-XXX):
 * <pre>
 * {bucket}/{cluster-id}/
 * ├── leader/
 * │   ├── resource_manager    # ResourceManager leader object
 * │   ├── dispatcher          # Dispatcher leader object
 * │   ├── rest_server         # REST server leader object
 * │   └── {job-id}            # JobManager leader object
 * ├── jobgraphs/
 * │   └── {job-id}            # ExecutionPlan storage
 * └── jobs/
 *     └── {job-id}/
 *         ├── checkpoints/    # Completed checkpoint metadata
 *         └── checkpoint_id_counter  # Checkpoint ID counter
 * </pre>
 */
public class S3HighAvailabilityServices extends AbstractHaServices {

    private static final Logger LOG = LoggerFactory.getLogger(S3HighAvailabilityServices.class);

    /** The S3 context containing client, bucket, paths, and configuration. */
    private final S3HaContext context;

    /**
     * Creates S3HighAvailabilityServices from configuration.
     * 
     * <p>This constructor extracts S3 connection parameters from the configuration
     * and initializes the S3 client and path settings.
     *
     * @param configuration Flink configuration containing S3 HA settings
     * @param clusterId The cluster identifier
     * @param ioExecutor Executor for running external IO operations
     * @param blobStoreService Service for blob store operations
     * @throws Exception if initialization fails
     */
    public S3HighAvailabilityServices(
            Configuration configuration,
            String clusterId,
            Executor ioExecutor,
            BlobStoreService blobStoreService) throws Exception {
        this(
                S3HaContext.fromConfiguration(configuration, clusterId),
                ioExecutor,
                blobStoreService);
    }

    /**
     * Internal constructor with explicit S3 context.
     * 
     * <p>This constructor is used when the S3 context is pre-configured,
     * enabling better testability and flexibility.
     *
     * @param context The S3 HA context containing client, bucket, and paths
     * @param ioExecutor Executor for running external IO operations
     * @param blobStoreService Service for blob store operations
     * @throws Exception if initialization fails
     */
    public S3HighAvailabilityServices(
            S3HaContext context,
            Executor ioExecutor,
            BlobStoreService blobStoreService) throws Exception {
        super(
                context.getConfiguration(),
                createLeaderElectionDriverFactory(context),
                ioExecutor,
                blobStoreService,
                createJobResultStore(context.getConfiguration(), ioExecutor));

        this.context = checkNotNull(context, "S3 context");

        LOG.info("Initialized S3 HA services for cluster '{}' at s3://{}/{}", 
                context.getClusterId(), context.getBucketName(), context.getClusterPath());
    }

    // ------------------------------------------------------------------------
    //  Factory Methods for Wiring
    // ------------------------------------------------------------------------

    /**
     * Creates the LeaderElectionDriverFactory for S3-based leader election.
     */
    private static LeaderElectionDriverFactory createLeaderElectionDriverFactory(S3HaContext context) {
        return new S3LeaderElectionDriverFactory(context);
    }

    /**
     * Creates the JobResultStore for storing job results.
     */
    private static JobResultStore createJobResultStore(
            Configuration configuration,
            Executor ioExecutor) throws Exception {
        // Use Flink's FileSystemJobResultStore for job results
        // This stores results in the high-availability storage directory
        return FileSystemJobResultStore.fromConfiguration(configuration, ioExecutor);
    }

    // ------------------------------------------------------------------------
    //  AbstractHaServices Implementation
    // ------------------------------------------------------------------------

    /**
     * Creates a leader retrieval service for the specified component.
     * 
     * <p>The leader retrieval service polls S3 for the leader information
     * of the specified component (ResourceManager, Dispatcher, JobManager, etc.).
     *
     * @param leaderName The leader component name (e.g., "resource_manager")
     * @return LeaderRetrievalService for the specified component
     */
    @Override
    protected LeaderRetrievalService createLeaderRetrievalService(String leaderName) {
        return new S3LeaderRetrievalService(context, leaderName);
    }

    /**
     * Creates the checkpoint recovery factory for S3-based checkpoint recovery.
     * 
     * <p>The factory creates:
     * <ul>
     *   <li>CompletedCheckpointStore - backed by S3StateHandleStore</li>
     *   <li>CheckpointIDCounter - backed by S3CheckpointIdCounter</li>
     * </ul>
     *
     * @return S3CheckpointRecoveryFactory instance
     */
    @Override
    protected CheckpointRecoveryFactory createCheckpointRecoveryFactory() throws Exception {
        LOG.debug("Creating S3 checkpoint recovery factory for cluster: {}", context.getClusterId());
        
        return new S3CheckpointRecoveryFactory(context, ioExecutor);
    }

    /**
     * Creates the execution plan store for S3-based job graph storage.
     * 
     * <p>The store uses S3StateHandleStore to persist execution plan handles,
     * with the actual data stored in the high-availability storage directory.
     *
     * @return S3-backed ExecutionPlanStore instance
     */
    @Override
    protected ExecutionPlanStore createExecutionPlanStore() throws Exception {
        LOG.debug("Creating S3 execution plan store for cluster: {}", context.getClusterId());
        
        return S3Utils.createExecutionPlanStore(context);
    }

    // ------------------------------------------------------------------------
    //  Lifecycle Management
    // ------------------------------------------------------------------------

    /**
     * Closes the S3 client and releases resources.
     */
    @Override
    protected void internalClose() throws Exception {
        LOG.info("Closing S3 HA services for cluster: {}", context.getClusterId());
        
        // Close S3 client to release HTTP connections
        if (context.getS3Client() != null) {
            context.getS3Client().close();
        }
    }

    /**
     * Cleans up all HA metadata in S3 for this cluster.
     * 
     * <p>Deletes all objects under the cluster path:
     * <ul>
     *   <li>leader/* - all leader election objects</li>
     *   <li>jobgraphs/* - all job graphs</li>
     *   <li>jobs/* - all job-specific metadata</li>
     * </ul>
     */
    @Override
    protected void internalCleanup() throws Exception {
        LOG.info("Cleaning up S3 HA data for cluster: {} at s3://{}/{}", 
                context.getClusterId(), context.getBucketName(), context.getClusterPath());

        deleteAllObjectsWithPrefix(context.getClusterPath());
    }

    /**
     * Cleans up job-specific HA metadata in S3.
     * 
     * <p>Deletes:
     * <ul>
     *   <li>leader/{job-id} - JobManager leader object</li>
     *   <li>jobgraphs/{job-id} - job graph</li>
     *   <li>jobs/{job-id}/* - all job-specific data</li>
     * </ul>
     *
     * @param jobID The job identifier
     */
    @Override
    protected void internalCleanupJobData(JobID jobID) throws Exception {
        LOG.info("Cleaning up S3 HA data for job: {} in cluster: {}", jobID, context.getClusterId());

        deleteAllObjectsWithPrefix(context.getLeaderPath(jobID.toString()));
        deleteAllObjectsWithPrefix(context.getJobGraphPath(jobID));
        deleteAllObjectsWithPrefix(context.getJobPath(jobID));
    }

    // ------------------------------------------------------------------------
    //  Leader Path Definitions
    // ------------------------------------------------------------------------

    @Override
    protected String getLeaderPathForResourceManager() {
        return S3HaConstants.RESOURCE_MANAGER_COMPONENT;
    }

    @Override
    protected String getLeaderPathForDispatcher() {
        return S3HaConstants.DISPATCHER_COMPONENT;
    }

    @Override
    protected String getLeaderPathForJobManager(final JobID jobID) {
        return S3HaConstants.JOB_MANAGER_COMPONENT + "-" + jobID.toString();
    }

    @Override
    protected String getLeaderPathForRestServer() {
        return S3HaConstants.REST_SERVER_COMPONENT;
    }

    // ------------------------------------------------------------------------
    //  Accessors for Testing
    // ------------------------------------------------------------------------

    /** Returns the S3 context. Package-private for testing. */
    S3HaContext getContext() {
        return context;
    }

    /** Returns the S3 client. Package-private for testing. */
    @Deprecated
    S3AsyncClient getS3Client() {
        return context.getS3Client();
    }

    /** Returns the bucket name. Package-private for testing. */
    @Deprecated
    String getBucketName() {
        return context.getBucketName();
    }

    /** Returns the cluster path. Package-private for testing. */
    @Deprecated
    String getClusterPath() {
        return context.getClusterPath();
    }

    /** Returns the cluster ID. Package-private for testing. */
    @Deprecated
    String getClusterId() {
        return context.getClusterId();
    }

    private void deleteAllObjectsWithPrefix(String prefix) throws Exception {
        String continuationToken = null;
        boolean hasMorePages;

        do {
            ListObjectsV2Request.Builder listRequestBuilder =
                    ListObjectsV2Request.builder()
                            .bucket(context.getBucketName())
                            .prefix(prefix);
            if (continuationToken != null) {
                listRequestBuilder.continuationToken(continuationToken);
            }

            ListObjectsV2Response response =
                    awaitFuture(context.getS3Client().listObjectsV2(listRequestBuilder.build()));

            for (S3Object object : response.contents()) {
                String key = object.key();
                if (key != null) {
                    awaitFuture(
                            context.getS3Client()
                                    .deleteObject(
                                            DeleteObjectRequest.builder()
                                                    .bucket(context.getBucketName())
                                                    .key(key)
                                                    .build()));
                }
            }

            continuationToken = response.nextContinuationToken();
            hasMorePages = Boolean.TRUE.equals(response.isTruncated());
        } while (hasMorePages);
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
}
