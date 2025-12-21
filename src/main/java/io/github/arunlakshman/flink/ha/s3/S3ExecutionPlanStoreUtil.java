package io.github.arunlakshman.flink.ha.s3;

import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.jobmanager.ExecutionPlanStoreUtil;

/**
 * Singleton {@link ExecutionPlanStoreUtil} implementation for S3.
 * 
 * <p>Handles conversion between JobIDs and S3 object key suffixes.
 * This follows the same pattern as {@code KubernetesExecutionPlanStoreUtil}.
 */
public enum S3ExecutionPlanStoreUtil implements ExecutionPlanStoreUtil {

    INSTANCE;

    /** Prefix for execution plan keys in S3. */
    public static final String EXECUTION_PLAN_STORE_KEY_PREFIX = "executionplan-";

    /**
     * Convert an S3 object key suffix to {@link JobID}.
     *
     * @param key execution plan key suffix from S3
     * @return the parsed {@link JobID}
     */
    @Override
    public JobID nameToJobID(String key) {
        return JobID.fromHexString(key.substring(EXECUTION_PLAN_STORE_KEY_PREFIX.length()));
    }

    /**
     * Convert a {@link JobID} to S3 object key suffix.
     *
     * @param jobID job id
     * @return a key suffix to store execution plan in S3
     */
    @Override
    public String jobIDToName(JobID jobID) {
        return EXECUTION_PLAN_STORE_KEY_PREFIX + jobID.toString();
    }
}
