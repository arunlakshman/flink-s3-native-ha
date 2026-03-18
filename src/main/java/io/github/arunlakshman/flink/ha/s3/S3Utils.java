package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.model.LeaderInformation;
import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.RecoveryClaimMode;
import org.apache.flink.runtime.checkpoint.CompletedCheckpoint;
import org.apache.flink.runtime.checkpoint.CompletedCheckpointStore;
import org.apache.flink.runtime.checkpoint.DefaultCompletedCheckpointStore;
import org.apache.flink.runtime.checkpoint.DefaultCompletedCheckpointStoreUtils;
import org.apache.flink.runtime.highavailability.HighAvailabilityServicesUtils;
import org.apache.flink.runtime.jobmanager.DefaultExecutionPlanStore;
import org.apache.flink.runtime.jobmanager.ExecutionPlanStore;
import org.apache.flink.runtime.jobmanager.NoOpExecutionPlanStoreWatcher;
import org.apache.flink.runtime.persistence.RetrievableStateStorageHelper;
import org.apache.flink.runtime.persistence.filesystem.FileSystemStateStorageHelper;
import org.apache.flink.runtime.state.SharedStateRegistryFactory;
import org.apache.flink.streaming.api.graph.ExecutionPlan;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.Optional;
import java.util.concurrent.Executor;

/**
 * Utility class for S3-based High Availability services.
 * 
 * <p>This class provides factory methods and utilities for wiring S3 HA components,
 * following the same patterns as {@code KubernetesUtils} in the Flink Kubernetes module.
 * 
 * <p>Key responsibilities:
 * <ul>
 *   <li>State storage helper creation</li>
 *   <li>Factory methods for creating state handle stores</li>
 *   <li>Leader information encoding/decoding</li>
 * </ul>
 * 
 * <p><b>Note:</b> Path helper methods have been moved to {@link S3HaContext} for
 * better encapsulation and to avoid scattered bucket/path information.
 */
public final class S3Utils {

    private static final Logger LOG = LoggerFactory.getLogger(S3Utils.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final String COMPLETED_CHECKPOINT_FILE_SUFFIX = "completedCheckpoint";
    private static final String EXECUTION_PLAN_FILE_PREFIX = "executionPlan";

    private S3Utils() {
        // Utility class - no instantiation
    }

    // ------------------------------------------------------------------------
    //  Leader Information Encoding/Decoding
    // ------------------------------------------------------------------------

    /**
     * Encodes leader information to a JSON string for S3 storage.
     *
     * @param leaderInfo The leader information to encode
     * @return JSON string representation
     */
    public static String encodeLeaderInformation(LeaderInformation leaderInfo) {
        if (leaderInfo == null) {
            throw new IllegalArgumentException("Leader information must not be null");
        }

        try {
            return OBJECT_MAPPER.writeValueAsString(leaderInfo);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Could not serialize leader information", e);
        }
    }

    /**
     * Parses leader information from a JSON string, returning empty on failure.
     *
     * @param json The JSON string to parse
     * @return Optional containing the parsed LeaderInformation, or empty on failure
     */
    public static Optional<LeaderInformation> parseLeaderInformationSafely(String json) {
        try {
            return Optional.of(parseLeaderInformation(json));
        } catch (Exception e) {
            LOG.debug("Could not parse leader information from: {}", json, e);
            return Optional.empty();
        }
    }

    /**
     * Parses leader information from a JSON string.
     *
     * @param json The JSON string to parse
     * @return The parsed LeaderInformation
     * @throws IllegalArgumentException if parsing fails
     */
    public static LeaderInformation parseLeaderInformation(String json) {
        if (json == null || json.trim().isEmpty()) {
            throw new IllegalArgumentException("Leader information JSON must not be null or empty");
        }

        try {
            return OBJECT_MAPPER.readValue(json, LeaderInformation.class);
        } catch (Exception e) {
            throw new IllegalArgumentException("Could not deserialize leader information", e);
        }
    }

    // ------------------------------------------------------------------------
    //  State Storage Helper Factory
    // ------------------------------------------------------------------------

    /**
     * Creates a RetrievableStateStorageHelper for storing state in the filesystem.
     *
     * @param configuration Flink configuration
     * @param prefix The prefix for stored files
     * @param <T> The type of state to store
     * @return A configured FileSystemStateStorageHelper
     * @throws Exception if creation fails
     */
    public static <T extends java.io.Serializable> RetrievableStateStorageHelper<T> 
            createStateStorageHelper(Configuration configuration, String prefix) throws Exception {
        return new FileSystemStateStorageHelper<>(
                HighAvailabilityServicesUtils.getClusterHighAvailableStoragePath(configuration),
                prefix);
    }

    // ------------------------------------------------------------------------
    //  Store Factory Methods
    // ------------------------------------------------------------------------

    /**
     * Creates a CompletedCheckpointStore backed by S3.
     *
     * <p>This method wires together:
     * <ul>
     *   <li>{@link S3StateHandleStore} - for storing checkpoint metadata in S3</li>
     *   <li>{@link S3CheckpointStoreUtil} - for checkpoint ID/key conversion</li>
     *   <li>{@link DefaultCompletedCheckpointStore} - Flink's default checkpoint store</li>
     * </ul>
     *
     * @param context S3 HA context containing client, bucket, and paths
     * @param jobId Job identifier
     * @param maxNumberOfCheckpointsToRetain Maximum checkpoints to retain
     * @param sharedStateRegistryFactory Factory for shared state registry
     * @param ioExecutor Executor for IO operations
     * @param recoveryClaimMode Recovery claim mode
     * @return A configured CompletedCheckpointStore
     * @throws Exception if creation fails
     */
    public static CompletedCheckpointStore createCompletedCheckpointStore(
            S3HaContext context,
            JobID jobId,
            int maxNumberOfCheckpointsToRetain,
            SharedStateRegistryFactory sharedStateRegistryFactory,
            Executor ioExecutor,
            RecoveryClaimMode recoveryClaimMode) throws Exception {

        // Create state storage helper for writing actual checkpoint data to DFS
        RetrievableStateStorageHelper<CompletedCheckpoint> stateStorage =
                createStateStorageHelper(context.getConfiguration(), COMPLETED_CHECKPOINT_FILE_SUFFIX);

        // Create S3StateHandleStore for storing checkpoint handles (pointers) in S3
        S3StateHandleStore<CompletedCheckpoint> stateHandleStore =
                new S3StateHandleStore<>(
                        context,
                        context.getCheckpointPath(jobId),
                        stateStorage);

        // Retrieve any existing completed checkpoints from S3
        Collection<CompletedCheckpoint> checkpoints =
                DefaultCompletedCheckpointStoreUtils.retrieveCompletedCheckpoints(
                        stateHandleStore, S3CheckpointStoreUtil.INSTANCE);

        return new DefaultCompletedCheckpointStore<>(
                maxNumberOfCheckpointsToRetain,
                stateHandleStore,
                S3CheckpointStoreUtil.INSTANCE,
                checkpoints,
                sharedStateRegistryFactory.create(ioExecutor, checkpoints, recoveryClaimMode),
                ioExecutor);
    }

    /**
     * Creates an ExecutionPlanStore backed by S3.
     *
     * <p>This method wires together:
     * <ul>
     *   <li>{@link S3StateHandleStore} - for storing execution plans in S3</li>
     *   <li>{@link S3ExecutionPlanStoreUtil} - for JobID/key conversion</li>
     *   <li>{@link DefaultExecutionPlanStore} - Flink's default execution plan store</li>
     * </ul>
     *
     * @param context S3 HA context containing client, bucket, and paths
     * @return A configured ExecutionPlanStore
     * @throws Exception if creation fails
     */
    public static ExecutionPlanStore createExecutionPlanStore(S3HaContext context) throws Exception {

        // Create state storage helper for writing actual execution plan data to DFS
        RetrievableStateStorageHelper<ExecutionPlan> stateStorage =
                createStateStorageHelper(context.getConfiguration(), EXECUTION_PLAN_FILE_PREFIX);

        // Create S3StateHandleStore for storing execution plan handles (pointers) in S3
        S3StateHandleStore<ExecutionPlan> stateHandleStore =
                new S3StateHandleStore<>(
                        context,
                        context.getJobGraphsBasePath(),
                        stateStorage);

                        return new DefaultExecutionPlanStore<>(
                            stateHandleStore,
                            NoOpExecutionPlanStoreWatcher.INSTANCE,
                            S3ExecutionPlanStoreUtil.INSTANCE);

    }
}
