package io.github.arunlakshman.flink.ha.s3.it;

import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

class MinioIntegrationTestSupportIT extends MinioIntegrationTestSupport {

    @Test
    void createContext_supportsBasicPutAndGet() throws Exception {
        S3HaContext context = createContext();
        String key = context.getClusterPath() + "/support-smoke/" + UUID.randomUUID();

        awaitFuture(
                context.getS3Client()
                        .putObject(
                                PutObjectRequest.builder()
                                        .bucket(context.getBucketName())
                                        .key(key)
                                        .build(),
                                AsyncRequestBody.fromString("smoke-body")));

        ResponseBytes<GetObjectResponse> response =
                awaitFuture(
                        context.getS3Client()
                                .getObject(
                                        GetObjectRequest.builder()
                                                .bucket(context.getBucketName())
                                                .key(key)
                                                .build(),
                                        AsyncResponseTransformer.toBytes()));

        assertEquals("smoke-body", response.asString(StandardCharsets.UTF_8));
    }
}
