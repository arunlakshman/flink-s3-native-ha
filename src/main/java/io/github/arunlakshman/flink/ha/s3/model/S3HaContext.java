package io.github.arunlakshman.flink.ha.s3.model;

import io.github.arunlakshman.flink.ha.s3.config.S3HaConfiguration;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.apache.flink.util.Preconditions;

import lombok.Getter;
import lombok.ToString;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3AsyncClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;

import java.net.URI;

/**
 * Immutable context object that encapsulates all S3-related connection and path information
 * for the S3 High Availability services.
 * 
 * <p>This class consolidates the scattered S3 bucket/folder information that was previously
 * duplicated across multiple HA component classes. It provides:
 * <ul>
 *   <li>S3 connection details (client, bucket name)</li>
 *   <li>Cluster identification (cluster ID, cluster path)</li>
 *   <li>Flink configuration</li>
 *   <li>Path helper methods for generating S3 keys</li>
 * </ul>
 * 
 * <p>Storage layout (as defined in FLIP-XXX):
 * <pre>
 * {bucket}/{cluster-path}/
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
@Getter
@ToString(of = {"bucketName", "clusterPath", "clusterId"})
public final class S3HaContext {

    /** The S3 async client for all S3 operations. */
    private final S3AsyncClient s3Client;

    /** The S3 bucket name where HA metadata is stored. */
    private final String bucketName;

    /** The cluster-specific base path in S3 (e.g., "flink-ha/my-cluster"). */
    private final String clusterPath;

    /** The cluster identifier. */
    private final String clusterId;

    /** Flink configuration. */
    private final Configuration configuration;

    /**
     * Creates an S3HaContext with all required parameters.
     *
     * @param s3Client The S3 async client
     * @param bucketName The S3 bucket name
     * @param clusterPath The cluster-specific base path
     * @param clusterId The cluster identifier
     * @param configuration Flink configuration
     */
    public S3HaContext(
            S3AsyncClient s3Client,
            String bucketName,
            String clusterPath,
            String clusterId,
            Configuration configuration) {
        this.s3Client = Preconditions.checkNotNull(s3Client, "S3 client");
        this.bucketName = Preconditions.checkNotNull(bucketName, "Bucket name");
        this.clusterPath = Preconditions.checkNotNull(clusterPath, "Cluster path");
        this.clusterId = Preconditions.checkNotNull(clusterId, "Cluster ID");
        this.configuration = Preconditions.checkNotNull(configuration, "Configuration");
    }

    /**
     * Creates an S3HaContext from Flink configuration.
     * 
     * <p>This factory method extracts S3 connection parameters from the configuration
     * and initializes the S3 client and path settings.
     *
     * @param configuration Flink configuration containing S3 HA settings
     * @param clusterId The cluster identifier
     * @return A configured S3HaContext
     */
    public static S3HaContext fromConfiguration(Configuration configuration, String clusterId) {
        Preconditions.checkNotNull(configuration, "Configuration");
        Preconditions.checkNotNull(clusterId, "Cluster ID");

        S3AsyncClient s3Client = createS3Client(configuration);
        String bucketName = getBucketName(configuration);
        String clusterPath = getClusterPath(configuration, clusterId);

        return new S3HaContext(s3Client, bucketName, clusterPath, clusterId, configuration);
    }

    // ------------------------------------------------------------------------
    //  Path Helper Methods
    // ------------------------------------------------------------------------

    /**
     * Gets the S3 key for a leader component.
     *
     * @param componentId The leader component identifier (e.g., "resource_manager")
     * @return The full S3 key for the leader object
     */
    public String getLeaderPath(String componentId) {
        return clusterPath + "/" + S3HaConstants.LEADER_PREFIX + componentId;
    }

    /**
     * Gets the S3 key prefix for job graphs.
     *
     * @param jobId The job identifier
     * @return The S3 key for the job graph
     */
    public String getJobGraphPath(JobID jobId) {
        return clusterPath + "/" + S3HaConstants.JOBGRAPHS_PREFIX + jobId.toString();
    }

    /**
     * Gets the S3 key prefix for job-specific data.
     *
     * @param jobId The job identifier
     * @return The S3 key prefix for job data
     */
    public String getJobPath(JobID jobId) {
        return clusterPath + "/" + S3HaConstants.JOBS_PREFIX + jobId.toString();
    }

    /**
     * Gets the S3 key prefix for checkpoints.
     *
     * @param jobId The job identifier
     * @return The S3 key prefix for checkpoints
     */
    public String getCheckpointPath(JobID jobId) {
        return getJobPath(jobId) + "/" + S3HaConstants.CHECKPOINTS_PREFIX;
    }

    /**
     * Gets the S3 key for the checkpoint ID counter.
     *
     * @param jobId The job identifier
     * @return The S3 key for the checkpoint ID counter
     */
    public String getCheckpointIdCounterPath(JobID jobId) {
        return getJobPath(jobId) + "/" + S3HaConstants.CHECKPOINT_ID_COUNTER;
    }

    /**
     * Gets the S3 key prefix for job graphs (without job ID).
     *
     * @return The S3 key prefix for job graphs
     */
    public String getJobGraphsBasePath() {
        return clusterPath + "/" + S3HaConstants.JOBGRAPHS_PREFIX;
    }

    /**
     * Creates a single leader key from a component ID.
     *
     * @param componentId The component identifier
     * @return The leader key
     */
    public String createSingleLeaderKey(String componentId) {
        return S3HaConstants.LEADER_PREFIX + componentId;
    }

    /**
     * Checks if a key is a leader key.
     *
     * @param key The key to check
     * @return true if the key is a leader key
     */
    public boolean isSingleLeaderKey(String key) {
        return key.startsWith(S3HaConstants.LEADER_PREFIX);
    }

    /**
     * Extracts the leader name from a leader key.
     *
     * @param key The leader key
     * @return The extracted leader name
     */
    public String extractLeaderName(String key) {
        return key.substring(S3HaConstants.LEADER_PREFIX.length());
    }

    // ------------------------------------------------------------------------
    //  S3 Client and Path Factory Methods (Internal)
    // ------------------------------------------------------------------------

    /**
     * Creates an S3AsyncClient from Flink configuration.
     *
     * @param configuration Flink configuration containing S3 HA settings
     * @return Configured S3AsyncClient
     */
    private static S3AsyncClient createS3Client(Configuration configuration) {
        Preconditions.checkNotNull(configuration, "Configuration");

        S3AsyncClientBuilder builder = S3AsyncClient.builder();

        String region = configuration.getString(S3HaConfiguration.S3_HA_REGION, null);
        String resolvedRegion = (region == null || region.isBlank()) ? "us-east-1" : region.trim();
        builder.region(Region.of(resolvedRegion));

        String endpoint = configuration.getString(S3HaConfiguration.S3_HA_ENDPOINT, null);
        if (endpoint != null && !endpoint.isBlank()) {
            builder.endpointOverride(URI.create(endpoint.trim()));
        }

        String accessKey = configuration.getString(S3HaConfiguration.S3_HA_ACCESS_KEY, null);
        String secretKey = configuration.getString(S3HaConfiguration.S3_HA_SECRET_KEY, null);
        if (accessKey != null && !accessKey.isBlank() && secretKey != null && !secretKey.isBlank()) {
            builder.credentialsProvider(
                    StaticCredentialsProvider.create(
                            AwsBasicCredentials.create(accessKey.trim(), secretKey.trim())));
        } else {
            builder.credentialsProvider(DefaultCredentialsProvider.create());
        }

        boolean pathStyleAccessEnabled =
                Boolean.parseBoolean(configuration.getString(S3HaConfiguration.S3_HA_PATH_STYLE, "false"));
        builder.serviceConfiguration(
                S3Configuration.builder().pathStyleAccessEnabled(pathStyleAccessEnabled).build());

        return builder.build();
    }

    /**
     * Extracts the S3 bucket name from the high-availability storage directory.
     *
     * @param configuration Flink configuration
     * @return The S3 bucket name
     */
    private static String getBucketName(Configuration configuration) {
        String storageDir = configuration.get(HighAvailabilityOptions.HA_STORAGE_PATH);
        Preconditions.checkNotNull(storageDir, "high-availability.storageDir must be configured");

        URI uri = URI.create(storageDir);
        Preconditions.checkArgument(
                "s3".equalsIgnoreCase(uri.getScheme()) || "s3a".equalsIgnoreCase(uri.getScheme()),
                "high-availability.storageDir must be an S3 URI (s3:// or s3a://)");

        return uri.getHost();
    }

    /**
     * Builds the cluster-specific base path from configuration.
     *
     * @param configuration Flink configuration
     * @param clusterId The cluster identifier
     * @return The base path for this cluster's HA data (e.g., "flink-ha/my-cluster")
     */
    private static String getClusterPath(Configuration configuration, String clusterId) {
        String storageDir = configuration.get(HighAvailabilityOptions.HA_STORAGE_PATH);
        URI uri = URI.create(storageDir);

        String path = uri.getPath();
        if (path.startsWith("/")) {
            path = path.substring(1);
        }
        if (path.endsWith("/")) {
            path = path.substring(0, path.length() - 1);
        }

        return path + "/" + clusterId;
    }
}

