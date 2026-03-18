package io.github.arunlakshman.flink.ha.s3.it;

import io.github.arunlakshman.flink.ha.s3.S3LeaderElectionDriver;
import io.github.arunlakshman.flink.ha.s3.S3LeaderRetrievalDriver;
import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.runtime.leaderelection.LeaderElectionDriver;
import org.apache.flink.runtime.leaderelection.LeaderInformation;
import org.apache.flink.runtime.leaderretrieval.LeaderRetrievalEventHandler;
import org.junit.jupiter.api.Test;

import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

class S3LeaderRetrievalDriverMinioIT extends MinioIntegrationTestSupport {

    private static final String COMPONENT_ID = "resource_manager";

    @Test
    void electionPublicationIsObservedByRetrievalDriver() throws Exception {
        S3HaContext context = createContext();
        String leaderPath = context.getLeaderPath(COMPONENT_ID);
        LeaderInformation expectedLeader = LeaderInformation.known(UUID.randomUUID(), "jm-a:6123");

        LeaderElectionDriver.Listener electionListener = mock(LeaderElectionDriver.Listener.class);
        LeaderRetrievalEventHandler retrievalHandler = mock(LeaderRetrievalEventHandler.class);

        try (S3LeaderElectionDriver electionDriver = new S3LeaderElectionDriver(context, electionListener);
                S3LeaderRetrievalDriver retrievalDriver =
                        new S3LeaderRetrievalDriver(context, leaderPath, retrievalHandler)) {
            electionDriver.publishLeaderInformation(COMPONENT_ID, expectedLeader);

            verify(retrievalHandler, timeout(2500))
                    .notifyLeaderAddress(
                            argThat(
                                    info ->
                                            expectedLeader.getLeaderAddress().equals(info.getLeaderAddress())
                                                    && expectedLeader
                                                            .getLeaderSessionID()
                                                            .equals(info.getLeaderSessionID())));
        }
    }

    @Test
    void lateSubscriberRetrievalDriverObservesCurrentLeader() throws Exception {
        S3HaContext context = createContext();
        String leaderPath = context.getLeaderPath(COMPONENT_ID);
        LeaderInformation expectedLeader = LeaderInformation.known(UUID.randomUUID(), "jm-b:6123");

        LeaderElectionDriver.Listener electionListener = mock(LeaderElectionDriver.Listener.class);
        LeaderRetrievalEventHandler firstHandler = mock(LeaderRetrievalEventHandler.class);
        LeaderRetrievalEventHandler lateHandler = mock(LeaderRetrievalEventHandler.class);

        try (S3LeaderElectionDriver electionDriver = new S3LeaderElectionDriver(context, electionListener);
                S3LeaderRetrievalDriver firstRetrieval =
                        new S3LeaderRetrievalDriver(context, leaderPath, firstHandler)) {
            electionDriver.publishLeaderInformation(COMPONENT_ID, expectedLeader);

            verify(firstHandler, timeout(2500))
                    .notifyLeaderAddress(
                            argThat(
                                    info ->
                                            expectedLeader.getLeaderAddress().equals(info.getLeaderAddress())
                                                    && expectedLeader
                                                            .getLeaderSessionID()
                                                            .equals(info.getLeaderSessionID())));

            try (S3LeaderRetrievalDriver lateRetrieval =
                    new S3LeaderRetrievalDriver(context, leaderPath, lateHandler)) {
                verify(lateHandler, timeout(2500))
                        .notifyLeaderAddress(
                                argThat(
                                        info ->
                                                expectedLeader.getLeaderAddress().equals(info.getLeaderAddress())
                                                        && expectedLeader
                                                                .getLeaderSessionID()
                                                                .equals(info.getLeaderSessionID())));
            }
        }
    }

    @Test
    void malformedLeaderPayloadDoesNotCrashAndValidUpdateIsObserved() throws Exception {
        S3HaContext context = createContext();
        String leaderPath = context.getLeaderPath(COMPONENT_ID);
        LeaderRetrievalEventHandler retrievalHandler = mock(LeaderRetrievalEventHandler.class);

        awaitFuture(
                context.getS3Client()
                        .putObject(
                                PutObjectRequest.builder()
                                        .bucket(context.getBucketName())
                                        .key(leaderPath)
                                        .build(),
                                AsyncRequestBody.fromBytes("{invalid-json".getBytes(StandardCharsets.UTF_8))));

        try (S3LeaderRetrievalDriver retrievalDriver =
                        new S3LeaderRetrievalDriver(context, leaderPath, retrievalHandler);
                S3LeaderElectionDriver electionDriver =
                        new S3LeaderElectionDriver(context, mock(LeaderElectionDriver.Listener.class))) {
            verify(retrievalHandler, never())
                    .notifyLeaderAddress(
                            argThat(info -> !info.isEmpty()));

            LeaderInformation expectedLeader = LeaderInformation.known(UUID.randomUUID(), "jm-c:6123");
            electionDriver.publishLeaderInformation(COMPONENT_ID, expectedLeader);

            verify(retrievalHandler, timeout(2500))
                    .notifyLeaderAddress(
                            argThat(
                                    info ->
                                            expectedLeader.getLeaderAddress().equals(info.getLeaderAddress())
                                                    && expectedLeader
                                                            .getLeaderSessionID()
                                                            .equals(info.getLeaderSessionID())));
        }
    }
}
