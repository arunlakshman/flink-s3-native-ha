package io.github.arunlakshman.flink.ha.s3;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.highavailability.HighAvailabilityServices;
import org.apache.flink.runtime.highavailability.HighAvailabilityServicesFactory;

import java.util.concurrent.Executor;

/**
 * Factory for creating S3-based High Availability services.
 * Implements HighAvailabilityServicesFactory to provide S3 HA backend for Flink.
 */
public class S3HaServicesFactory implements HighAvailabilityServicesFactory {

    @Override
    public HighAvailabilityServices createHAServices(Configuration configuration, Executor executor) {
        throw new UnsupportedOperationException("TODO: Implement S3HaServicesFactory.createHAServices");
    }
}

