package io.github.arunlakshman.flink.ha.s3.model;

import lombok.experimental.UtilityClass;

/**
 * Constants for S3 HA object paths and naming conventions.
 */
@UtilityClass
public class S3HaConstants {

    // S3 path prefixes
    public static final String LEADER_PREFIX = "leader/";
    public static final String JOBGRAPHS_PREFIX = "jobgraphs/";
    public static final String JOBS_PREFIX = "jobs/";
    public static final String CHECKPOINTS_PREFIX = "checkpoints/";
    public static final String CHECKPOINT_ID_COUNTER = "checkpoint_id_counter";

    // Leader component names
    public static final String RESOURCE_MANAGER_COMPONENT = "resource_manager";
    public static final String DISPATCHER_COMPONENT = "dispatcher";
    public static final String REST_SERVER_COMPONENT = "rest_server";
    public static final String JOB_MANAGER_COMPONENT = "jobmanager";
}

