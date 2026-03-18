package io.github.arunlakshman.flink.ha.s3.model;

import io.github.arunlakshman.flink.ha.s3.config.S3HaConfiguration;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class S3HaContextTest {

    @Test
    void fromConfiguration_buildsContext_whenStorageDirIsValidS3Uri() {
        Configuration configuration = new Configuration();
        configuration.set(HighAvailabilityOptions.HA_STORAGE_PATH, "s3://bucket-a/flink-ha");

        S3HaContext context = S3HaContext.fromConfiguration(configuration, "cluster-a");

        assertEquals("bucket-a", context.getBucketName());
        assertEquals("flink-ha/cluster-a", context.getClusterPath());
        assertEquals("cluster-a", context.getClusterId());
        assertNotNull(context.getS3Client());
        context.getS3Client().close();
    }

    @Test
    void fromConfiguration_rejectsNonS3StorageUriScheme() {
        Configuration configuration = new Configuration();
        configuration.set(HighAvailabilityOptions.HA_STORAGE_PATH, "file:///tmp/flink-ha");

        assertThrows(
                IllegalArgumentException.class,
                () -> S3HaContext.fromConfiguration(configuration, "cluster-a"));
    }

    @Test
    void fromConfiguration_acceptsOptionalClientSettings() {
        Configuration configuration = new Configuration();
        configuration.set(HighAvailabilityOptions.HA_STORAGE_PATH, "s3://bucket-a/flink-ha");
        configuration.setString(S3HaConfiguration.S3_HA_REGION, "us-west-2");
        configuration.setString(S3HaConfiguration.S3_HA_ENDPOINT, "http://127.0.0.1:9000");
        configuration.setString(S3HaConfiguration.S3_HA_PATH_STYLE, "true");
        configuration.setString(S3HaConfiguration.S3_HA_ACCESS_KEY, "minio");
        configuration.setString(S3HaConfiguration.S3_HA_SECRET_KEY, "miniopass");

        S3HaContext context = S3HaContext.fromConfiguration(configuration, "cluster-b");

        assertEquals("bucket-a", context.getBucketName());
        assertEquals("flink-ha/cluster-b", context.getClusterPath());
        assertNotNull(context.getS3Client());
        context.getS3Client().close();
    }
}
