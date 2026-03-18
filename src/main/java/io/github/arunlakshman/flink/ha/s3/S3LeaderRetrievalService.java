package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.runtime.leaderretrieval.LeaderRetrievalEventHandler;
import org.apache.flink.runtime.leaderretrieval.LeaderRetrievalListener;
import org.apache.flink.runtime.leaderretrieval.LeaderRetrievalService;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * S3-based leader retrieval service implementation.
 * 
 * <p>This service polls S3 for leader information and notifies the registered
 * listener when the leader changes. It wraps an {@link S3LeaderRetrievalDriver}
 * and manages its lifecycle.
 * 
 * <p>The service is created by {@link S3HighAvailabilityServices#createLeaderRetrievalService}
 * and receives the pre-configured S3 context.
 */
public class S3LeaderRetrievalService implements LeaderRetrievalService {

    private static final Logger LOG = LoggerFactory.getLogger(S3LeaderRetrievalService.class);

    /** The S3 context containing client, bucket, paths, and configuration. */
    private final S3HaContext context;

    /** The full S3 key path for the leader object (e.g., "flink-ha/my-cluster/leader/resource_manager"). */
    private final String leaderPath;

    /** The underlying driver that performs the actual S3 polling. */
    private volatile S3LeaderRetrievalDriver driver;

    /**
     * Creates an S3LeaderRetrievalService with pre-configured S3 context.
     *
     * @param context The S3 HA context containing client, bucket, and paths
     * @param leaderName The leader component name (e.g., "resource_manager")
     */
    public S3LeaderRetrievalService(
            S3HaContext context,
            String leaderName) {
        this.context = checkNotNull(context, "S3 context");
        this.leaderPath = checkNotNull(context.getLeaderPath(leaderName), "Leader path");
        LOG.debug("Creating leader retrieval service for '{}' at path: {}", leaderName, this.leaderPath);
    }

    /**
     * Starts the leader retrieval service.
     * 
     * <p>Creates an {@link S3LeaderRetrievalDriver} that begins polling S3 for
     * leader information. The provided listener is notified whenever the leader
     * changes.
     *
     * @param listener The listener to notify of leader changes
     * @throws Exception if starting the service fails
     */
    @Override
    public void start(LeaderRetrievalListener listener) throws Exception {
        checkNotNull(listener, "Listener");
        
        LOG.info("Starting S3 leader retrieval service for path: s3://{}/{}", 
                context.getBucketName(), leaderPath);

        // Create an event handler that adapts LeaderRetrievalListener to LeaderRetrievalEventHandler
        LeaderRetrievalEventHandler eventHandler = new LeaderRetrievalEventHandler() {
            @Override
            public void notifyLeaderAddress(
                    org.apache.flink.runtime.leaderelection.LeaderInformation leaderInfo) {
                if (leaderInfo == null || leaderInfo.isEmpty()) {
                    listener.notifyLeaderAddress(null, null);
                } else {
                    listener.notifyLeaderAddress(
                            leaderInfo.getLeaderAddress(), 
                            leaderInfo.getLeaderSessionID());
                }
            }
        };

        // Create and start the driver
        this.driver = new S3LeaderRetrievalDriver(context, leaderPath, eventHandler);
    }

    /**
     * Stops the leader retrieval service.
     * 
     * <p>Closes the underlying {@link S3LeaderRetrievalDriver}, stopping the
     * S3 polling and releasing resources.
     *
     * @throws Exception if stopping the service fails
     */
    @Override
    public void stop() throws Exception {
        LOG.info("Stopping S3 leader retrieval service for path: s3://{}/{}", 
                context.getBucketName(), leaderPath);

        if (driver != null) {
            driver.close();
            driver = null;
        }
    }

    // ------------------------------------------------------------------------
    //  Accessors for Testing
    // ------------------------------------------------------------------------

    /** Returns the S3 context. Package-private for testing. */
    S3HaContext getContext() {
        return context;
    }

    /** Returns the leader path. Package-private for testing. */
    String getLeaderPath() {
        return leaderPath;
    }
}
