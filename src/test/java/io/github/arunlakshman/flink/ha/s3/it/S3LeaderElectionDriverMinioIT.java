package io.github.arunlakshman.flink.ha.s3.it;

import io.github.arunlakshman.flink.ha.s3.S3LeaderElectionDriver;
import io.github.arunlakshman.flink.ha.s3.S3Utils;
import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.apache.flink.runtime.leaderelection.LeaderElectionDriver;
import org.apache.flink.runtime.leaderelection.LeaderInformation;
import org.junit.jupiter.api.Test;

import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class S3LeaderElectionDriverMinioIT extends MinioIntegrationTestSupport {

    private static final String COMPONENT_ID = "resource_manager";
    private static final String DISPATCHER_COMPONENT_ID = "dispatcher";

    @Test
    void twoContendersOnlyOneRetainsLeadership() throws Exception {
        S3HaContext context = createContext();
        LeaderElectionDriver.Listener firstListener = mock(LeaderElectionDriver.Listener.class);
        LeaderElectionDriver.Listener secondListener = mock(LeaderElectionDriver.Listener.class);

        S3LeaderElectionDriver firstDriver = new S3LeaderElectionDriver(context, firstListener);
        S3LeaderElectionDriver secondDriver = new S3LeaderElectionDriver(context, secondListener);

        firstDriver.publishLeaderInformation(COMPONENT_ID, knownLeader("leader-a"));
        secondDriver.publishLeaderInformation(COMPONENT_ID, knownLeader("leader-b"));

        assertTrue(firstDriver.hasLeadership());
        assertFalse(secondDriver.hasLeadership());
        verify(secondListener, times(1)).onRevokeLeadership();

        firstDriver.close();
        secondDriver.close();
    }

    @Test
    void staleEtagConflictRevokesLeadership() throws Exception {
        S3HaContext context = createContext();
        LeaderElectionDriver.Listener listener = mock(LeaderElectionDriver.Listener.class);
        S3LeaderElectionDriver driver = new S3LeaderElectionDriver(context, listener);

        LeaderInformation initial = knownLeader("leader-a");
        driver.publishLeaderInformation(COMPONENT_ID, initial);
        assertTrue(driver.hasLeadership());

        String key = context.getLeaderPath(COMPONENT_ID);
        overwriteLeaderObject(
                context,
                key,
                "leader-external",
                UUID.randomUUID().toString(),
                System.currentTimeMillis(),
                15_000L);

        driver.publishLeaderInformation(COMPONENT_ID, knownLeader("leader-a-updated"));

        verify(listener, times(1)).onRevokeLeadership();
        assertFalse(driver.hasLeadership());
        driver.close();
    }

    @Test
    void hasLeadershipReturnsFalseWhenLeaseExpiresRemotely() throws Exception {
        S3HaContext context = createContext();
        LeaderElectionDriver.Listener listener = mock(LeaderElectionDriver.Listener.class);
        S3LeaderElectionDriver driver = new S3LeaderElectionDriver(context, listener);

        LeaderInformation leader = knownLeader("leader-a");
        driver.publishLeaderInformation(COMPONENT_ID, leader);
        assertTrue(driver.hasLeadership());

        String key = context.getLeaderPath(COMPONENT_ID);
        overwriteLeaderObject(
                context,
                key,
                leader.getLeaderAddress(),
                leader.getLeaderSessionID().toString(),
                System.currentTimeMillis() - 60_000L,
                1_000L);

        assertFalse(driver.hasLeadership());
        driver.close();
    }

    @Test
    void replacementContendersCanReelectAfterLeaderCloses() throws Exception {
        S3HaContext context = createContext();
        LeaderElectionDriver.Listener firstListener = mock(LeaderElectionDriver.Listener.class);
        LeaderElectionDriver.Listener secondListener = mock(LeaderElectionDriver.Listener.class);
        LeaderElectionDriver.Listener thirdListener = mock(LeaderElectionDriver.Listener.class);

        S3LeaderElectionDriver first = new S3LeaderElectionDriver(context, firstListener);
        S3LeaderElectionDriver second = new S3LeaderElectionDriver(context, secondListener);
        S3LeaderElectionDriver third = new S3LeaderElectionDriver(context, thirdListener);

        first.publishLeaderInformation(COMPONENT_ID, knownLeader("leader-1"));
        assertTrue(first.hasLeadership());

        first.close();
        second.publishLeaderInformation(COMPONENT_ID, knownLeader("leader-2"));
        assertTrue(second.hasLeadership());

        second.close();
        third.publishLeaderInformation(COMPONENT_ID, knownLeader("leader-3"));
        assertTrue(third.hasLeadership());

        third.close();
    }

    @Test
    void nonOwnerDeleteIsNoopForActiveLeaderObject() throws Exception {
        S3HaContext context = createContext();
        LeaderElectionDriver.Listener ownerListener = mock(LeaderElectionDriver.Listener.class);
        LeaderElectionDriver.Listener nonOwnerListener = mock(LeaderElectionDriver.Listener.class);

        S3LeaderElectionDriver ownerDriver = new S3LeaderElectionDriver(context, ownerListener);
        S3LeaderElectionDriver nonOwnerDriver = new S3LeaderElectionDriver(context, nonOwnerListener);

        ownerDriver.publishLeaderInformation(COMPONENT_ID, knownLeader("owner"));
        assertTrue(ownerDriver.hasLeadership());

        nonOwnerDriver.publishLeaderInformation(COMPONENT_ID, knownLeader("contender"));
        assertFalse(nonOwnerDriver.hasLeadership());
        nonOwnerDriver.deleteLeaderInformation(COMPONENT_ID);

        assertTrue(ownerDriver.hasLeadership());
        ownerDriver.close();
        nonOwnerDriver.close();
    }

    @Test
    void differentLeaderComponentsRemainIsolated() throws Exception {
        S3HaContext context = createContext();
        LeaderElectionDriver.Listener rmListener = mock(LeaderElectionDriver.Listener.class);
        LeaderElectionDriver.Listener dispatcherListener = mock(LeaderElectionDriver.Listener.class);

        S3LeaderElectionDriver rmDriver = new S3LeaderElectionDriver(context, rmListener);
        S3LeaderElectionDriver dispatcherDriver = new S3LeaderElectionDriver(context, dispatcherListener);

        rmDriver.publishLeaderInformation(COMPONENT_ID, knownLeader("rm"));
        dispatcherDriver.publishLeaderInformation(DISPATCHER_COMPONENT_ID, knownLeader("dispatcher"));

        assertTrue(rmDriver.hasLeadership());
        assertTrue(dispatcherDriver.hasLeadership());

        rmDriver.close();
        dispatcherDriver.close();
    }

    @Test
    void concurrentContendersTakeOverExpiredLeaseWithSingleWinner() throws Exception {
        S3HaContext context = createContext();
        String key = context.getLeaderPath(COMPONENT_ID);
        overwriteLeaderObject(
                context,
                key,
                "expired-leader",
                UUID.randomUUID().toString(),
                System.currentTimeMillis() - 120_000L,
                1_000L);

        int contenders = 6;
        List<S3LeaderElectionDriver> drivers = new ArrayList<>();
        for (int i = 0; i < contenders; i++) {
            drivers.add(new S3LeaderElectionDriver(context, mock(LeaderElectionDriver.Listener.class)));
        }

        ExecutorService executor = Executors.newFixedThreadPool(contenders);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < contenders; i++) {
                int contenderId = i;
                futures.add(
                        executor.submit(
                                () ->
                                        drivers.get(contenderId)
                                                .publishLeaderInformation(
                                                        COMPONENT_ID, knownLeader("contender-" + contenderId))));
            }
            for (Future<?> future : futures) {
                future.get();
            }

            int winners = 0;
            for (S3LeaderElectionDriver driver : drivers) {
                if (driver.hasLeadership()) {
                    winners++;
                }
            }
            assertEquals(1, winners);
        } finally {
            executor.shutdownNow();
            for (S3LeaderElectionDriver driver : drivers) {
                driver.close();
            }
        }
    }

    private static LeaderInformation knownLeader(String addressPrefix) {
        return LeaderInformation.known(UUID.randomUUID(), addressPrefix + ":6123");
    }

    private static void overwriteLeaderObject(
            S3HaContext context,
            String key,
            String leaderAddress,
            String leaderSessionId,
            long leaseTimestamp,
            long leaseDuration) throws Exception {
        io.github.arunlakshman.flink.ha.s3.model.LeaderInformation payload =
                new io.github.arunlakshman.flink.ha.s3.model.LeaderInformation(
                        leaderAddress,
                        leaderSessionId,
                        leaseTimestamp,
                        leaseDuration,
                        COMPONENT_ID,
                        context.getClusterId(),
                        null);

        awaitFuture(
                context.getS3Client()
                        .putObject(
                                PutObjectRequest.builder()
                                        .bucket(context.getBucketName())
                                        .key(key)
                                        .build(),
                                AsyncRequestBody.fromBytes(
                                        S3Utils.encodeLeaderInformation(payload)
                                                .getBytes(StandardCharsets.UTF_8))));
    }
}
