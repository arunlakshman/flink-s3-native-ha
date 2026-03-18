package io.github.arunlakshman.flink.ha.s3;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.blob.BlobUtils;
import org.apache.flink.runtime.highavailability.HighAvailabilityServices;
import org.apache.flink.runtime.highavailability.HighAvailabilityServicesFactory;

import java.util.concurrent.Executor;

/**
 * Factory for creating S3-based High Availability services.
 * Implements HighAvailabilityServicesFactory to provide S3 HA backend for Flink.
 */
public class S3HaServicesFactory implements HighAvailabilityServicesFactory {

    @Override
    public HighAvailabilityServices createHAServices(Configuration configuration, Executor ioExecutor) {
        try {
            final String clusterId = configuration.getString("high-availability.cluster-id", null);
            if (clusterId == null || clusterId.trim().isEmpty()) {
                throw new IllegalArgumentException("Missing required config: high-availability.cluster-id");
            }
            // BlobStoreService is not required for S3 HA (can be null here as in Kubernetes reference)
            return new S3HighAvailabilityServices(configuration, clusterId, ioExecutor, BlobUtils.createBlobStoreFromConfig(configuration));
        } catch (Exception e) {
            throw new RuntimeException("Could not create S3HighAvailabilityServices.", e);
        }
    }
}

