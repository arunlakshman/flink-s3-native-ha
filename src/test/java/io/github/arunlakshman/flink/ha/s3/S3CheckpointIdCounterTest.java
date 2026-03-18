package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.api.common.JobStatus;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class S3CheckpointIdCounterTest {

    @Test
    void startInitializesMissingCounterToZero() throws Exception {
        S3AsyncClient s3Client = mock(S3AsyncClient.class);
        S3HaContext context = mock(S3HaContext.class);
        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn("bucket-a");

        when(s3Client.getObject(
                any(GetObjectRequest.class),
                anyGetObjectTransformer()))
                .thenReturn(CompletableFuture.failedFuture(s3Exception(404)))
                .thenReturn(CompletableFuture.completedFuture(counterBytes(0L, "etag-0")));

        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-0").build()));

        S3CheckpointIdCounter counter = new S3CheckpointIdCounter(context, "cluster/jobs/job-1/checkpoint_id_counter");
        counter.start();

        assertEquals(0L, counter.get());
        verify(s3Client).putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));
    }

    @Test
    void getAndIncrementUsesIfMatchAndReturnsPreviousValue() throws Exception {
        S3AsyncClient s3Client = mock(S3AsyncClient.class);
        S3HaContext context = mock(S3HaContext.class);
        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn("bucket-a");

        when(s3Client.getObject(
                any(GetObjectRequest.class),
                anyGetObjectTransformer()))
                .thenReturn(CompletableFuture.completedFuture(counterBytes(5L, "etag-5")));

        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-6").build()));

        S3CheckpointIdCounter counter = new S3CheckpointIdCounter(context, "cluster/jobs/job-1/checkpoint_id_counter");

        long previous = counter.getAndIncrement();

        assertEquals(5L, previous);
        assertEquals(6L, counter.get());
        verify(s3Client).putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));
    }

    @Test
    void getAndIncrementRetriesOn412Conflict() throws Exception {
        S3AsyncClient s3Client = mock(S3AsyncClient.class);
        S3HaContext context = mock(S3HaContext.class);
        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn("bucket-a");

        when(s3Client.getObject(
                any(GetObjectRequest.class),
                anyGetObjectTransformer()))
                .thenReturn(CompletableFuture.completedFuture(counterBytes(10L, "etag-10")))
                .thenReturn(CompletableFuture.completedFuture(counterBytes(11L, "etag-11")));

        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.failedFuture(s3Exception(412)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-12").build()));

        S3CheckpointIdCounter counter = new S3CheckpointIdCounter(context, "cluster/jobs/job-1/checkpoint_id_counter");

        long previous = counter.getAndIncrement();

        assertEquals(11L, previous);
        assertEquals(12L, counter.get());
        verify(s3Client, times(2)).putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));
    }

    @Test
    void setCountWritesUsingCurrentEtag() throws Exception {
        S3AsyncClient s3Client = mock(S3AsyncClient.class);
        S3HaContext context = mock(S3HaContext.class);
        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn("bucket-a");

        when(s3Client.getObject(
                any(GetObjectRequest.class),
                anyGetObjectTransformer()))
                .thenReturn(CompletableFuture.completedFuture(counterBytes(7L, "etag-7")));

        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-42").build()));

        S3CheckpointIdCounter counter = new S3CheckpointIdCounter(context, "cluster/jobs/job-1/checkpoint_id_counter");
        counter.setCount(42L);

        assertEquals(42L, counter.get());
        verify(s3Client).putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));
    }

    @Test
    void shutdownDeletesCounterForFinishedStatus() throws Exception {
        S3AsyncClient s3Client = mock(S3AsyncClient.class);
        S3HaContext context = mock(S3HaContext.class);
        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn("bucket-a");
        when(s3Client.deleteObject(any(DeleteObjectRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));

        S3CheckpointIdCounter counter = new S3CheckpointIdCounter(context, "cluster/jobs/job-1/checkpoint_id_counter");

        counter.shutdown(JobStatus.FINISHED).get();

        verify(s3Client).deleteObject(any(DeleteObjectRequest.class));
    }

    @Test
    void shutdownDoesNotDeleteCounterForFailedStatus() throws Exception {
        S3AsyncClient s3Client = mock(S3AsyncClient.class);
        S3HaContext context = mock(S3HaContext.class);
        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn("bucket-a");

        S3CheckpointIdCounter counter = new S3CheckpointIdCounter(context, "cluster/jobs/job-1/checkpoint_id_counter");

        counter.shutdown(JobStatus.FAILED).get();

        verify(s3Client, never()).deleteObject(any(DeleteObjectRequest.class));
    }

    @Test
    void shutdownTreatsDelete404AsSuccess() throws Exception {
        S3AsyncClient s3Client = mock(S3AsyncClient.class);
        S3HaContext context = mock(S3HaContext.class);
        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn("bucket-a");
        when(s3Client.deleteObject(any(DeleteObjectRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(s3Exception(404)));

        S3CheckpointIdCounter counter = new S3CheckpointIdCounter(context, "cluster/jobs/job-1/checkpoint_id_counter");

        CompletableFuture<Void> result = counter.shutdown(JobStatus.FINISHED);
        assertTrue(result.isDone());
        result.get();
    }

    @Test
    void shutdownPropagatesDeleteFailureForNon404() {
        S3AsyncClient s3Client = mock(S3AsyncClient.class);
        S3HaContext context = mock(S3HaContext.class);
        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn("bucket-a");
        when(s3Client.deleteObject(any(DeleteObjectRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(s3Exception(500)));

        S3CheckpointIdCounter counter = new S3CheckpointIdCounter(context, "cluster/jobs/job-1/checkpoint_id_counter");

        CompletableFuture<Void> result = counter.shutdown(JobStatus.FINISHED);
        assertThrows(ExecutionException.class, result::get);
    }

    private static ResponseBytes<GetObjectResponse> counterBytes(long value, String etag) {
        return ResponseBytes.fromByteArray(
                GetObjectResponse.builder().eTag(etag).build(),
                String.valueOf(value).getBytes(StandardCharsets.UTF_8));
    }

    private static AsyncResponseTransformer<GetObjectResponse, ResponseBytes<GetObjectResponse>> anyGetObjectTransformer() {
        return any();
    }

    private static AwsServiceException s3Exception(int statusCode) {
        return (AwsServiceException) S3Exception.builder().statusCode(statusCode).message("test-exception").build();
    }
}
