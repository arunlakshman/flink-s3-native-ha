package io.github.arunlakshman.flink.ha.s3.config;

import lombok.experimental.UtilityClass;

/**
 * Configuration constants for S3 High Availability implementation.
 * Contains all configuration keys as defined in the FLIP.
 */
@UtilityClass
public class S3HaConfiguration {

    // S3-specific configurations
    public static final String S3_HA_ENDPOINT = "s3.ha.endpoint";
    public static final String S3_HA_REGION = "s3.ha.region";
    public static final String S3_HA_ACCESS_KEY = "s3.ha.access-key";
    public static final String S3_HA_SECRET_KEY = "s3.ha.secret-key";
    public static final String S3_HA_AWS_CREDENTIALS_PROVIDER = "s3.ha.aws.credentials.provider";
    public static final String S3_HA_PATH_STYLE = "s3.ha.path-style";

    // Leader election settings
    public static final String S3_HA_LEADER_LEASE_DURATION = "s3.ha.leader.lease-duration";
    public static final String S3_HA_LEADER_RENEW_INTERVAL = "s3.ha.leader.renew-interval";
    public static final String S3_HA_LEADER_RETRY_INTERVAL = "s3.ha.leader.retry-interval";

    // Polling settings
    public static final String S3_HA_RETRIEVAL_POLL_INTERVAL = "s3.ha.retrieval.poll-interval";
    public static final String S3_HA_RETRIEVAL_MAX_BACKOFF = "s3.ha.retrieval.max-backoff";

    // Threading settings
    public static final String S3_HA_COORDINATION_SHUTDOWN_TIMEOUT = "s3.ha.coordination.shutdown-timeout";
    public static final String S3_HA_S3_OPERATION_TIMEOUT = "s3.ha.s3-operation.timeout";

    // Default values
    public static final long DEFAULT_LEASE_DURATION = 15000L; // 15 seconds
    public static final long DEFAULT_RENEW_INTERVAL = 5000L; // 5 seconds
    public static final long DEFAULT_RETRY_INTERVAL = 1000L; // 1 second
    public static final long DEFAULT_POLL_INTERVAL = 2000L; // 2 seconds
    public static final long DEFAULT_MAX_BACKOFF = 30000L; // 30 seconds
    public static final long DEFAULT_SHUTDOWN_TIMEOUT = 10000L; // 10 seconds
    public static final long DEFAULT_S3_OPERATION_TIMEOUT = 30000L; // 30 seconds
}

