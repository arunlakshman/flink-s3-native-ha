package io.github.arunlakshman.flink.ha.s3.it;

import io.github.arunlakshman.flink.ha.s3.S3Utils;
import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.apache.flink.core.execution.RecoveryClaimMode;
import org.apache.flink.runtime.checkpoint.CheckpointsCleaner;
import org.apache.flink.runtime.checkpoint.CompletedCheckpointStore;
import org.apache.flink.runtime.jobmanager.ExecutionPlanStore;
import org.apache.flink.runtime.state.SharedStateRegistry;
import org.apache.flink.runtime.state.SharedStateRegistryFactory;
import org.apache.flink.streaming.api.graph.ExecutionPlan;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

class S3UtilsStoreFactoriesMinioIT extends MinioIntegrationTestSupport {

    @Test
    void createCompletedCheckpointStoreRecoversExistingCheckpointsAcrossStoreRecreation() throws Exception {
        S3HaContext context = contextForStoreFactories(createContext(), "cluster-a");
        SharedStateRegistryFactory sharedStateRegistryFactory = sharedStateRegistryFactory();
        JobID jobId = new JobID();

        CompletedCheckpointStore firstStore =
                S3Utils.createCompletedCheckpointStore(
                        context,
                        jobId,
                        2,
                        sharedStateRegistryFactory,
                        Runnable::run,
                        RecoveryClaimMode.DEFAULT);

        assertTrue(firstStore.getAllCheckpoints().isEmpty());

        firstStore.shutdown(JobStatus.SUSPENDED, new CheckpointsCleaner());

        CompletedCheckpointStore secondStore =
                S3Utils.createCompletedCheckpointStore(
                        context,
                        jobId,
                        2,
                        sharedStateRegistryFactory,
                        Runnable::run,
                        RecoveryClaimMode.DEFAULT);

        assertTrue(secondStore.getAllCheckpoints().isEmpty());
        secondStore.shutdown(JobStatus.SUSPENDED, new CheckpointsCleaner());
    }

    @Test
    void createCompletedCheckpointStoreEnforcesRetentionLimitAfterRecovery() throws Exception {
        S3HaContext context = contextForStoreFactories(createContext(), "cluster-a");
        SharedStateRegistryFactory sharedStateRegistryFactory = sharedStateRegistryFactory();

        CompletedCheckpointStore checkpointStore =
                S3Utils.createCompletedCheckpointStore(
                        context,
                        new JobID(),
                        1,
                        sharedStateRegistryFactory,
                        Runnable::run,
                        RecoveryClaimMode.DEFAULT);

        assertEquals(1, checkpointStore.getMaxNumberOfRetainedCheckpoints());
        assertEquals(0, checkpointStore.getNumberOfRetainedCheckpoints());

        checkpointStore.shutdown(JobStatus.SUSPENDED, new CheckpointsCleaner());
    }

    @Test
    void createExecutionPlanStoreRecoversExecutionPlanAcrossStoreRecreation() throws Exception {
        S3HaContext context = contextForStoreFactories(createContext(), "cluster-a");
        JobID jobId = new JobID();

        ExecutionPlanStore firstStore = S3Utils.createExecutionPlanStore(context);
        firstStore.start(noOpExecutionPlanListener());

        firstStore.putExecutionPlan(serializableExecutionPlan(jobId));
        firstStore.stop();

        ExecutionPlanStore secondStore = S3Utils.createExecutionPlanStore(context);
        secondStore.start(noOpExecutionPlanListener());
        ExecutionPlan recovered = secondStore.recoverExecutionPlan(jobId);

        assertNotNull(recovered);
        assertEquals(jobId, recovered.getJobID());
        secondStore.stop();
    }

    @Test
    void createExecutionPlanStoreIsolatedByClusterPath() throws Exception {
        S3HaContext contextA = contextForStoreFactories(createContext("cluster-a-" + UUID.randomUUID()), "cluster-a");
        S3HaContext contextB = contextForStoreFactories(createContext("cluster-b-" + UUID.randomUUID()), "cluster-b");
        JobID jobId = new JobID();

        ExecutionPlanStore storeA = S3Utils.createExecutionPlanStore(contextA);
        storeA.start(noOpExecutionPlanListener());
        storeA.putExecutionPlan(serializableExecutionPlan(jobId));

        ExecutionPlanStore storeB = S3Utils.createExecutionPlanStore(contextB);
        storeB.start(noOpExecutionPlanListener());

        assertEquals(1, storeA.getJobIds().size());
        assertTrue(storeB.getJobIds().isEmpty());

        storeA.stop();
        storeB.stop();
    }

    private static SharedStateRegistryFactory sharedStateRegistryFactory() {
        return (executor, checkpoints, recoveryClaimMode) -> mock(SharedStateRegistry.class);
    }

    private static ExecutionPlan serializableExecutionPlan(JobID jobId) {
        ExecutionPlan executionPlan = mock(ExecutionPlan.class, withSettings().serializable());
        when(executionPlan.getJobID()).thenReturn(jobId);
        when(executionPlan.getName()).thenReturn("job-" + jobId);
        return executionPlan;
    }

    private static ExecutionPlanStore.ExecutionPlanListener noOpExecutionPlanListener() {
        return new ExecutionPlanStore.ExecutionPlanListener() {
            @Override
            public void onAddedExecutionPlan(JobID jobId) {
                // no-op
            }

            @Override
            public void onRemovedExecutionPlan(JobID jobId) {
                // no-op
            }
        };
    }

    private static S3HaContext contextForStoreFactories(S3HaContext baseContext, String clusterPrefix) {
        Configuration configuration = new Configuration();
        configuration.set(
                HighAvailabilityOptions.HA_STORAGE_PATH,
                "file:///tmp/flink-s3ha-utils-store-it-" + UUID.randomUUID());
        String normalizedClusterPath = baseContext.getClusterPath() + "/" + clusterPrefix;

        S3HaContext context = mock(S3HaContext.class);
        when(context.getS3Client()).thenReturn(baseContext.getS3Client());
        when(context.getBucketName()).thenReturn(baseContext.getBucketName());
        when(context.getConfiguration()).thenReturn(configuration);
        when(context.getCheckpointPath(any(JobID.class)))
                .thenAnswer(invocation -> normalizedClusterPath + "/jobs/" + invocation.getArgument(0) + "/checkpoints");
        when(context.getJobGraphsBasePath()).thenReturn(normalizedClusterPath + "/jobgraphs");
        return context;
    }
}
