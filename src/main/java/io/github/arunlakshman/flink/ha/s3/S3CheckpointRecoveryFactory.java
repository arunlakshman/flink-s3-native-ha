package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.api.common.JobID;
import org.apache.flink.core.execution.RecoveryClaimMode;
import org.apache.flink.runtime.checkpoint.CheckpointIDCounter;
import org.apache.flink.runtime.checkpoint.CheckpointRecoveryFactory;
import org.apache.flink.runtime.checkpoint.CompletedCheckpointStore;
import org.apache.flink.runtime.state.SharedStateRegistryFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executor;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * S3-based checkpoint recovery factory implementation.
 * 
 * <p>Creates checkpoint ID counters and completed checkpoint stores backed by S3.
 * This factory is wired into {@link S3HighAvailabilityServices} and uses
 * {@link S3Utils} methods to create the underlying stores.
 * 
 * <p>For each job, this factory creates:
 * <ul>
 *   <li>{@link CompletedCheckpointStore} - via {@link S3Utils#createCompletedCheckpointStore}</li>
 *   <li>{@link CheckpointIDCounter} - via {@link S3CheckpointIdCounter}</li>
 * </ul>
 * 
 * <p>Storage layout for checkpoints:
 * <pre>
 * {bucket}/{cluster-path}/jobs/{job-id}/
 * ├── checkpoints/
 * │   ├── checkpoint-0000000000000000001  # First checkpoint
 * │   ├── checkpoint-0000000000000000002  # Second checkpoint
 * │   └── ...
 * └── checkpoint_id_counter               # Atomic counter
 * </pre>
 */
public class S3CheckpointRecoveryFactory implements CheckpointRecoveryFactory {

    private static final Logger LOG = LoggerFactory.getLogger(S3CheckpointRecoveryFactory.class);

    /** The S3 context containing client, bucket, paths, and configuration. */
    private final S3HaContext context;

    /** Executor for IO operations. */
    private final Executor ioExecutor;

    /**
     * Creates an S3CheckpointRecoveryFactory with pre-configured S3 context.
     *
     * @param context The S3 HA context containing client, bucket, and paths
     * @param ioExecutor Executor for IO operations
     */
    public S3CheckpointRecoveryFactory(
            S3HaContext context,
            Executor ioExecutor) {
        this.context = checkNotNull(context, "S3 context");
        this.ioExecutor = checkNotNull(ioExecutor, "IO executor");
    }

    /**
     * Creates a CompletedCheckpointStore for the given job.
     * 
     * <p>The store uses {@link S3StateHandleStore} to persist checkpoint
     * handles in S3, with the actual checkpoint data stored in the
     * high-availability storage directory.
     *
     * @param jobId The job identifier
     * @param maxNumberOfCheckpointsToRetain Maximum number of checkpoints to retain
     * @param sharedStateRegistryFactory Factory for creating the shared state registry
     * @param executor Executor for IO operations
     * @param recoveryClaimMode The recovery claim mode
     * @return A CompletedCheckpointStore backed by S3
     * @throws Exception if store creation fails
     */
    @Override
    public CompletedCheckpointStore createRecoveredCompletedCheckpointStore(
            JobID jobId,
            int maxNumberOfCheckpointsToRetain,
            SharedStateRegistryFactory sharedStateRegistryFactory,
            Executor executor,
            RecoveryClaimMode recoveryClaimMode) throws Exception {
        
        LOG.info("Creating S3 completed checkpoint store for job: {}", jobId);

        return S3Utils.createCompletedCheckpointStore(
                context,
                jobId,
                maxNumberOfCheckpointsToRetain,
                sharedStateRegistryFactory,
                executor,
                recoveryClaimMode);
    }

    /**
     * Creates a CheckpointIDCounter for the given job.
     * 
     * <p>The counter uses S3 conditional PUT operations for atomic
     * get-and-increment semantics. The counter value is stored at:
     * {@code {cluster-path}/jobs/{job-id}/checkpoint_id_counter}
     *
     * @param jobId The job identifier
     * @return A CheckpointIDCounter backed by S3
     * @throws Exception if counter creation fails
     */
    @Override
    public CheckpointIDCounter createCheckpointIDCounter(JobID jobId) throws Exception {
        LOG.info("Creating S3 checkpoint ID counter for job: {}", jobId);

        String counterPath = context.getCheckpointIdCounterPath(jobId);
        
        return new S3CheckpointIdCounter(context, counterPath);
    }

    // ------------------------------------------------------------------------
    //  Accessors for Testing
    // ------------------------------------------------------------------------

    /** Returns the S3 context. Package-private for testing. */
    S3HaContext getContext() {
        return context;
    }
}
