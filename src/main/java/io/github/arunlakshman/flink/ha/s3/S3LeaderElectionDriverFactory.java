package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.runtime.leaderelection.LeaderElectionDriver;
import org.apache.flink.runtime.leaderelection.LeaderElectionDriverFactory;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Factory for creating S3-based leader election drivers.
 * 
 * <p>Implements {@link LeaderElectionDriverFactory} to create {@link S3LeaderElectionDriver}
 * instances that use S3 for lease-based leader election.
 * 
 * <p>This factory is wired into {@link S3HighAvailabilityServices} and receives the
 * pre-configured S3 context. When {@link #create(LeaderElectionDriver.Listener)}
 * is called, it creates a new driver instance with the shared S3 context.
 */
public class S3LeaderElectionDriverFactory implements LeaderElectionDriverFactory {

    /** The S3 context containing client, bucket, paths, and configuration. */
    private final S3HaContext context;

    /**
     * Creates an S3LeaderElectionDriverFactory with pre-configured S3 context.
     *
     * @param context The S3 HA context containing client, bucket, and paths
     */
    public S3LeaderElectionDriverFactory(S3HaContext context) {
        this.context = checkNotNull(context, "S3 context");
    }

    /**
     * Creates a new S3LeaderElectionDriver instance.
     * 
     * <p>The driver uses the shared S3 context and the provided listener 
     * for leader election notifications.
     *
     * @param listener The listener to notify of leader election events
     * @return A new S3LeaderElectionDriver instance
     * @throws Exception if driver creation fails
     */
    @Override
    public LeaderElectionDriver create(LeaderElectionDriver.Listener listener) throws Exception {
        return new S3LeaderElectionDriver(context, listener);
    }
}
