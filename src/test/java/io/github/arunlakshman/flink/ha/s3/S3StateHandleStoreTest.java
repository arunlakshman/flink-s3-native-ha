package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;
import io.github.arunlakshman.flink.ha.s3.model.StringResourceVersion;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.persistence.RetrievableStateStorageHelper;
import org.apache.flink.runtime.state.RetrievableStateHandle;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class S3StateHandleStoreTest {

    private static final String BUCKET = "bucket-a";
    private static final String BASE_PATH = "cluster/jobs/job-1/checkpoints";

    private S3AsyncClient s3Client;
    private S3HaContext context;
    private RetrievableStateStorageHelper<String> storageHelper;
    private S3StateHandleStore<String> store;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        s3Client = mock(S3AsyncClient.class);
        context = mock(S3HaContext.class);
        storageHelper = mock(RetrievableStateStorageHelper.class);

        when(context.getS3Client()).thenReturn(s3Client);
        when(context.getBucketName()).thenReturn(BUCKET);

        store = new S3StateHandleStore<>(context, BASE_PATH, storageHelper);
    }

    @Test
    void addAndLock_createsEntryAndAcquiresLock_whenPathAbsent() throws Exception {
        TestRetrievableStateHandle stateHandle = new TestRetrievableStateHandle("value-1");
        when(storageHelper.store("value-1")).thenReturn(stateHandle);
        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-data").build()))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-lock").build()));

        RetrievableStateHandle<String> result = store.addAndLock("entry-a", "value-1");

        assertEquals("value-1", result.retrieveState());
        verify(s3Client, times(2)).putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));
    }

    @Test
    void replace_updatesEntry_whenVersionMatches() throws Exception {
        TestRetrievableStateHandle stateHandle = new TestRetrievableStateHandle("value-2");
        when(storageHelper.store("value-2")).thenReturn(stateHandle);
        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-updated").build()));

        store.replace("entry-a", StringResourceVersion.valueOf("etag-prev"), "value-2");

        verify(s3Client).putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));
    }

    @Test
    void replace_throwsOnConflict_whenVersionMismatch412() throws Exception {
        TestRetrievableStateHandle stateHandle = new TestRetrievableStateHandle("value-3");
        when(storageHelper.store("value-3")).thenReturn(stateHandle);
        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.failedFuture(awsServiceException(412)));

        assertThrows(
                AwsServiceException.class,
                () -> store.replace("entry-a", StringResourceVersion.valueOf("etag-stale"), "value-3"));
    }

    @Test
    void getAndLock_returnsHandleAndAcquiresLock_whenEntryExists() throws Exception {
        byte[] serialized = serializeObject(new TestRetrievableStateHandle("value-4"));
        when(s3Client.getObject(
                any(GetObjectRequest.class),
                org.mockito.ArgumentMatchers.<
                                AsyncResponseTransformer<
                                        GetObjectResponse, ResponseBytes<GetObjectResponse>>>
                        any()))
                .thenReturn(CompletableFuture.completedFuture(responseBytes(serialized, "etag-existing")));
        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("etag-lock").build()));

        RetrievableStateHandle<String> result = store.getAndLock("entry-a");

        assertEquals("value-4", result.retrieveState());
        verify(s3Client).putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));
    }

    @Test
    void exists_returnsNotExisting_whenHead404() throws Exception {
        when(s3Client.headObject(any(HeadObjectRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(awsServiceException(404)));

        StringResourceVersion version = store.exists("entry-a");

        assertFalse(version.isExisting());
    }

    @Test
    void release_deletesOwnLock() throws Exception {
        when(s3Client.deleteObject(org.mockito.ArgumentMatchers.<DeleteObjectRequest>any()))
                .thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));

        store.release("entry-a");

        verify(s3Client).deleteObject(
                org.mockito.ArgumentMatchers.<DeleteObjectRequest>argThat(
                        request -> request.key().contains("/statehandles/entry-a/locks/")));
    }

    @Test
    void releaseAndTryRemove_deletesData_whenNoOtherLocksExist() throws Exception {
        when(s3Client.deleteObject(org.mockito.ArgumentMatchers.<DeleteObjectRequest>any()))
                .thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));
        when(s3Client.listObjectsV2(any(ListObjectsV2Request.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        ListObjectsV2Response.builder().contents(List.of()).build()));

        boolean removed = store.releaseAndTryRemove("entry-a");

        assertTrue(removed);
        verify(s3Client, times(2))
                .deleteObject(org.mockito.ArgumentMatchers.<DeleteObjectRequest>any());
        verify(s3Client).deleteObject(
                org.mockito.ArgumentMatchers.<DeleteObjectRequest>argThat(
                        request -> request.key().endsWith("/statehandles/entry-a/data")));
    }

    @Test
    void releaseAndTryRemove_keepsData_whenOtherValidLocksExist() throws Exception {
        when(s3Client.deleteObject(org.mockito.ArgumentMatchers.<DeleteObjectRequest>any()))
                .thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));
        when(s3Client.listObjectsV2(any(ListObjectsV2Request.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        ListObjectsV2Response.builder()
                                .contents(List.of(
                                        S3Object.builder()
                                                .key(BASE_PATH + "/statehandles/entry-a/locks/other-node")
                                                .build()))
                                .build()));
        String validLeasePayload = System.currentTimeMillis() + ",60000";
        when(s3Client.getObject(
                any(GetObjectRequest.class),
                org.mockito.ArgumentMatchers.<
                                AsyncResponseTransformer<
                                        GetObjectResponse, ResponseBytes<GetObjectResponse>>>
                        any()))
                .thenReturn(CompletableFuture.completedFuture(responseBytes(validLeasePayload, "etag-lock")));

        boolean removed = store.releaseAndTryRemove("entry-a");

        assertFalse(removed);
        verify(s3Client, times(1))
                .deleteObject(org.mockito.ArgumentMatchers.<DeleteObjectRequest>any());
        verify(s3Client, times(0)).deleteObject(
                org.mockito.ArgumentMatchers.<DeleteObjectRequest>argThat(
                        request -> request.key().endsWith("/statehandles/entry-a/data")));
    }

    @Test
    void getAllHandles_listsOnlyDataEntries() throws Exception {
        when(s3Client.listObjectsV2(any(ListObjectsV2Request.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        ListObjectsV2Response.builder()
                                .contents(List.of(
                                        S3Object.builder()
                                                .key(BASE_PATH + "/statehandles/alpha/data")
                                                .build(),
                                        S3Object.builder()
                                                .key(BASE_PATH + "/statehandles/alpha/locks/node-a")
                                                .build(),
                                        S3Object.builder()
                                                .key(BASE_PATH + "/statehandles/beta/data")
                                                .build(),
                                        S3Object.builder()
                                                .key(BASE_PATH + "/other/non-data")
                                                .build()))
                                .build()));

        Collection<String> handles = store.getAllHandles();

        assertEquals(Set.of("alpha", "beta"), new HashSet<>(handles));
    }

    @Test
    void getAllAndLock_returnsAllHandlesAndAcquiresLocks_forDataEntries() throws Exception {
        when(s3Client.listObjectsV2(any(ListObjectsV2Request.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        ListObjectsV2Response.builder()
                                .contents(List.of(
                                        S3Object.builder().key(BASE_PATH + "/statehandles/alpha/data").build(),
                                        S3Object.builder().key(BASE_PATH + "/statehandles/beta/data").build()))
                                .build()));
        when(s3Client.getObject(
                any(GetObjectRequest.class),
                org.mockito.ArgumentMatchers.<
                                AsyncResponseTransformer<
                                        GetObjectResponse, ResponseBytes<GetObjectResponse>>>
                        any()))
                .thenReturn(CompletableFuture.completedFuture(
                        responseBytes(serializeObject(new TestRetrievableStateHandle("value-alpha")), "etag-a")))
                .thenReturn(CompletableFuture.completedFuture(
                        responseBytes(serializeObject(new TestRetrievableStateHandle("value-beta")), "etag-b")));
        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("lock-1").build()))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("lock-2").build()));

        List<Tuple2<RetrievableStateHandle<String>, String>> results = store.getAllAndLock();

        assertEquals(2, results.size());
        assertEquals(Set.of("alpha", "beta"), Set.of(results.get(0).f1, results.get(1).f1));
        assertEquals(Set.of("value-alpha", "value-beta"),
                Set.of(results.get(0).f0.retrieveState(), results.get(1).f0.retrieveState()));
        verify(s3Client, times(2)).putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));
    }

    @Test
    void getAllAndLock_skipsNonDataObjects() throws Exception {
        when(s3Client.listObjectsV2(any(ListObjectsV2Request.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        ListObjectsV2Response.builder()
                                .contents(List.of(
                                        S3Object.builder().key(BASE_PATH + "/statehandles/alpha/data").build(),
                                        S3Object.builder().key(BASE_PATH + "/statehandles/alpha/locks/node-a").build(),
                                        S3Object.builder().key(BASE_PATH + "/misc/object").build()))
                                .build()));
        when(s3Client.getObject(
                any(GetObjectRequest.class),
                org.mockito.ArgumentMatchers.<
                                AsyncResponseTransformer<
                                        GetObjectResponse, ResponseBytes<GetObjectResponse>>>
                        any()))
                .thenReturn(CompletableFuture.completedFuture(
                        responseBytes(serializeObject(new TestRetrievableStateHandle("value-alpha")), "etag-a")));
        when(s3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
                .thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().eTag("lock-1").build()));

        List<Tuple2<RetrievableStateHandle<String>, String>> results = store.getAllAndLock();

        assertEquals(1, results.size());
        assertEquals("alpha", results.get(0).f1);
        assertEquals("value-alpha", results.get(0).f0.retrieveState());
        verify(s3Client, times(1)).getObject(
                any(GetObjectRequest.class),
                org.mockito.ArgumentMatchers.<
                                AsyncResponseTransformer<
                                        GetObjectResponse, ResponseBytes<GetObjectResponse>>>
                        any());
    }

    @Test
    void getAllAndLock_returnsEmpty_whenNoDataObjects() throws Exception {
        when(s3Client.listObjectsV2(any(ListObjectsV2Request.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        ListObjectsV2Response.builder()
                                .contents(List.of(
                                        S3Object.builder().key(BASE_PATH + "/statehandles/alpha/locks/node-a").build(),
                                        S3Object.builder().key(BASE_PATH + "/misc/object").build()))
                                .build()));

        List<Tuple2<RetrievableStateHandle<String>, String>> results = store.getAllAndLock();

        assertTrue(results.isEmpty());
        verify(s3Client, times(0)).getObject(
                any(GetObjectRequest.class),
                org.mockito.ArgumentMatchers.<
                                AsyncResponseTransformer<
                                        GetObjectResponse, ResponseBytes<GetObjectResponse>>>
                        any());
    }

    @Test
    void releaseAll_deletesOnlyCurrentInstanceLocks() throws Exception {
        String ownLockNodeId = getLockNodeId(store);
        when(s3Client.listObjectsV2(any(ListObjectsV2Request.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        ListObjectsV2Response.builder()
                                .contents(List.of(
                                        S3Object.builder()
                                                .key(BASE_PATH + "/statehandles/alpha/locks/" + ownLockNodeId)
                                                .build(),
                                        S3Object.builder()
                                                .key(BASE_PATH + "/statehandles/beta/locks/" + ownLockNodeId)
                                                .build(),
                                        S3Object.builder()
                                                .key(BASE_PATH + "/statehandles/alpha/locks/other-node")
                                                .build()))
                                .build()));
        when(s3Client.deleteObject(org.mockito.ArgumentMatchers.<DeleteObjectRequest>any()))
                .thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));

        store.releaseAll();

        verify(s3Client, times(2))
                .deleteObject(org.mockito.ArgumentMatchers.<DeleteObjectRequest>argThat(
                        request -> request.key().endsWith("/locks/" + ownLockNodeId)));
    }

    @Test
    void releaseAll_isIdempotent_whenNoOwnLocksExist() throws Exception {
        when(s3Client.listObjectsV2(any(ListObjectsV2Request.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        ListObjectsV2Response.builder()
                                .contents(List.of(
                                        S3Object.builder()
                                                .key(BASE_PATH + "/statehandles/alpha/locks/node-a")
                                                .build(),
                                        S3Object.builder()
                                                .key(BASE_PATH + "/statehandles/beta/locks/node-b")
                                                .build()))
                                .build()));

        store.releaseAll();

        verify(s3Client, times(0)).deleteObject(org.mockito.ArgumentMatchers.<DeleteObjectRequest>any());
    }

    @Test
    void clearEntries_deletesAllObjectsUnderStatehandlesPrefix() throws Exception {
        when(s3Client.listObjectsV2(any(ListObjectsV2Request.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        ListObjectsV2Response.builder()
                                .contents(List.of(
                                        S3Object.builder().key(BASE_PATH + "/statehandles/alpha/data").build(),
                                        S3Object.builder().key(BASE_PATH + "/statehandles/alpha/locks/node-a").build(),
                                        S3Object.builder().key(BASE_PATH + "/statehandles/beta/data").build()))
                                .build()));
        when(s3Client.deleteObject(org.mockito.ArgumentMatchers.<DeleteObjectRequest>any()))
                .thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));

        store.clearEntries();

        verify(s3Client, times(3))
                .deleteObject(org.mockito.ArgumentMatchers.<DeleteObjectRequest>any());
    }

    @Test
    void clearEntries_handlesEmptyPrefixWithoutFailure() throws Exception {
        when(s3Client.listObjectsV2(any(ListObjectsV2Request.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        ListObjectsV2Response.builder().contents(List.of()).build()));

        store.clearEntries();

        verify(s3Client, times(0)).deleteObject(org.mockito.ArgumentMatchers.<DeleteObjectRequest>any());
    }

    private static ResponseBytes<GetObjectResponse> responseBytes(String payload, String etag) {
        return responseBytes(payload.getBytes(StandardCharsets.UTF_8), etag);
    }

    private static ResponseBytes<GetObjectResponse> responseBytes(byte[] payload, String etag) {
        return ResponseBytes.fromByteArray(GetObjectResponse.builder().eTag(etag).build(), payload);
    }

    private static AwsServiceException awsServiceException(int statusCode) {
        return (AwsServiceException) S3Exception.builder().statusCode(statusCode).message("test-exception").build();
    }

    private static byte[] serializeObject(Serializable value) throws Exception {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
                ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(value);
            oos.flush();
            return baos.toByteArray();
        }
    }

    private static String getLockNodeId(S3StateHandleStore<?> stateHandleStore) throws Exception {
        java.lang.reflect.Field lockNodeIdField = S3StateHandleStore.class.getDeclaredField("lockNodeId");
        lockNodeIdField.setAccessible(true);
        return (String) lockNodeIdField.get(stateHandleStore);
    }

    private static final class TestRetrievableStateHandle
            implements RetrievableStateHandle<String> {

        private static final long serialVersionUID = 1L;

        private final String value;

        private TestRetrievableStateHandle(String value) {
            this.value = value;
        }

        @Override
        public String retrieveState() {
            return value;
        }

        @Override
        public void discardState() {
            // no-op for tests
        }

        @Override
        public long getStateSize() {
            return value.length();
        }
    }
}
