package io.github.arunlakshman.flink.ha.s3;

import org.apache.flink.runtime.checkpoint.CheckpointStoreUtil;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Singleton {@link CheckpointStoreUtil} implementation for S3.
 * 
 * <p>Handles conversion between checkpoint IDs and S3 object key suffixes.
 * This follows the same pattern as {@code KubernetesCheckpointStoreUtil}.
 */
public enum S3CheckpointStoreUtil implements CheckpointStoreUtil {

    INSTANCE;

    private static final Logger LOG = LoggerFactory.getLogger(S3CheckpointStoreUtil.class);

    /** Prefix for checkpoint keys in S3. */
    public static final String CHECKPOINT_ID_KEY_PREFIX = "checkpoint-";

    /**
     * Convert a checkpoint id into an S3 object key suffix.
     *
     * @param checkpointId to convert to the key
     * @return key suffix created from the given checkpoint id
     */
    @Override
    public String checkpointIDToName(long checkpointId) {
        return CHECKPOINT_ID_KEY_PREFIX + String.format("%019d", checkpointId);
    }

    /**
     * Converts an S3 object key suffix to the checkpoint id.
     *
     * @param key S3 object key suffix
     * @return Checkpoint id parsed from the key
     */
    @Override
    public long nameToCheckpointID(String key) {
        try {
            return Long.parseLong(key.substring(CHECKPOINT_ID_KEY_PREFIX.length()));
        } catch (NumberFormatException e) {
            LOG.warn(
                    "Could not parse checkpoint id from {}. This indicates that the "
                            + "checkpoint id to path conversion has changed.",
                    key);
            return INVALID_CHECKPOINT_ID;
        }
    }
}
