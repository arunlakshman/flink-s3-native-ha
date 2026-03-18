package io.github.arunlakshman.flink.ha.s3.it;

import io.github.arunlakshman.flink.ha.s3.S3CheckpointIdCounter;
import io.github.arunlakshman.flink.ha.s3.model.S3HaContext;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3CheckpointIdCounterMinioIT extends MinioIntegrationTestSupport {

    @Test
    void startInitializesMissingCounterToZero() throws Exception {
        S3HaContext context = createContext();
        String counterPath = createIsolatedCounterPath(context, "job-" + UUID.randomUUID());

        S3CheckpointIdCounter counter = new S3CheckpointIdCounter(context, counterPath);
        counter.start();

        assertEquals(0L, counter.get());
    }

    @Test
    void getAndIncrementPersistsAndReturnsPreviousValue() throws Exception {
        S3HaContext context = createContext();
        String counterPath = createIsolatedCounterPath(context, "job-" + UUID.randomUUID());

        S3CheckpointIdCounter counter = new S3CheckpointIdCounter(context, counterPath);
        counter.start();

        long previous = counter.getAndIncrement();
        long next = counter.getAndIncrement();

        assertEquals(0L, previous);
        assertEquals(1L, next);
        assertEquals(2L, counter.get());
    }

    @Test
    void getAndIncrementRetriesWhenEtagBecomesStale() throws Exception {
        S3HaContext context = createContext();
        String counterPath = createIsolatedCounterPath(context, "job-" + UUID.randomUUID());

        S3CheckpointIdCounter firstCounter = new S3CheckpointIdCounter(context, counterPath);
        S3CheckpointIdCounter secondCounter = new S3CheckpointIdCounter(context, counterPath);

        firstCounter.start();
        secondCounter.start();

        long firstPrevious = firstCounter.getAndIncrement();
        long secondPrevious = secondCounter.getAndIncrement();

        assertEquals(0L, firstPrevious);
        assertEquals(1L, secondPrevious);
        assertEquals(2L, secondCounter.get());
    }

    @Test
    void concurrentIncrementsProduceUniqueMonotonicValues() throws Exception {
        S3HaContext context = createContext();
        String counterPath = createIsolatedCounterPath(context, "job-" + UUID.randomUUID());

        S3CheckpointIdCounter counter = new S3CheckpointIdCounter(context, counterPath);
        counter.start();

        int threads = 6;
        int incrementsPerThread = 4;
        int totalIncrements = threads * incrementsPerThread;

        ExecutorService executorService = Executors.newFixedThreadPool(threads);
        try {
            List<Callable<Long>> tasks = new ArrayList<>();
            for (int i = 0; i < totalIncrements; i++) {
                tasks.add(counter::getAndIncrement);
            }

            List<Future<Long>> futures = executorService.invokeAll(tasks);
            Set<Long> observed = new HashSet<>();
            for (Future<Long> future : futures) {
                observed.add(future.get());
            }

            assertEquals(totalIncrements, observed.size());
            for (long expected = 0; expected < totalIncrements; expected++) {
                assertTrue(observed.contains(expected));
            }
            assertEquals(totalIncrements, counter.get());
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void restartedCounterLoadsPersistedValue() throws Exception {
        S3HaContext context = createContext();
        String counterPath = createIsolatedCounterPath(context, "job-" + UUID.randomUUID());

        S3CheckpointIdCounter first = new S3CheckpointIdCounter(context, counterPath);
        first.start();
        first.getAndIncrement();
        first.getAndIncrement();
        assertEquals(2L, first.get());

        S3CheckpointIdCounter restarted = new S3CheckpointIdCounter(context, counterPath);
        restarted.start();

        assertEquals(2L, restarted.get());
        assertEquals(2L, restarted.getAndIncrement());
        assertEquals(3L, restarted.get());
    }
}
