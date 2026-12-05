package edu.hse.concurrency.cache;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(10)
class AsyncCacheContractTest {

    private static final Duration FRESH = Duration.ofSeconds(1);
    private static final Duration STALE = Duration.ofSeconds(2);
    private static final CacheConfig CONFIG = new CacheConfig(FRESH, STALE, Duration.ofSeconds(5), 1, 16);

    @Test
    void ttlStartsAtPublicationAndIncludesExactBoundaries() throws Exception {
        var clock = new AtomicLong();
        var calls = new AtomicInteger();
        var initial = new CompletableFuture<String>();
        var refresh = new CompletableFuture<String>();
        try (var cache = new AsyncCacheImpl<String, String>(CONFIG, (key, ignored) ->
                calls.incrementAndGet() == 1 ? initial : refresh, clock::get)) {
            var first = cache.get("key");
            long publishedAt = Duration.ofSeconds(20).toNanos();
            clock.set(publishedAt);
            initial.complete("first");
            assertEquals("first", first.get(2, SECONDS));

            clock.set(publishedAt + FRESH.toNanos() - 1);
            assertEquals("first", cache.get("key").getNow(null));
            assertEquals(1, calls.get());

            clock.incrementAndGet();
            assertEquals("first", cache.get("key").getNow(null));
            clock.set(publishedAt + FRESH.plus(STALE).toNanos() - 1);
            assertEquals("first", cache.get("key").getNow(null));
            clock.incrementAndGet();
            var expired = cache.get("key");
            assertFalse(expired.isDone());
            refresh.complete("second");
            assertEquals("second", expired.get(2, SECONDS));

            clock.addAndGet(FRESH.toNanos() - 1);
            assertEquals("second", cache.get("key").getNow(null));
            assertEquals(2, calls.get());
        }
    }

    @Test
    void zeroStaleTtlMakesTheFreshBoundaryAMiss() throws Exception {
        var config = new CacheConfig(FRESH, Duration.ZERO, Duration.ofSeconds(5), 1, 8);
        var clock = new AtomicLong();
        var calls = new AtomicInteger();
        var next = new CompletableFuture<String>();
        try (var cache = new AsyncCacheImpl<String, String>(config, (key, ignored) ->
                calls.incrementAndGet() == 1 ? CompletableFuture.completedFuture("old") : next, clock::get)) {
            assertEquals("old", cache.get("key").get(2, SECONDS));
            clock.set(FRESH.toNanos());
            var expired = cache.get("key");
            assertFalse(expired.isDone());
            next.complete("new");
            assertEquals("new", expired.get(2, SECONDS));
            assertEquals(2, calls.get());
        }
    }

    @RepeatedTest(10)
    void concurrentMissesShareOneAttemptAndCallerMutationIsLocal() throws Exception {
        var calls = new AtomicInteger();
        var source = new CompletableFuture<String>();
        var start = new CountDownLatch(1);
        try (var callers = Executors.newVirtualThreadPerTaskExecutor();
             var cache = new AsyncCacheImpl<String, String>(CONFIG, (key, ignored) -> {
                 calls.incrementAndGet();
                 return source;
             })) {
            var requests = new ArrayList<Future<CompletableFuture<String>>>();
            for (int index = 0; index < 96; index++) {
                requests.add(callers.submit(() -> {
                    start.await();
                    return cache.get("key");
                }));
            }
            start.countDown();
            var views = new ArrayList<CompletableFuture<String>>();
            for (var request : requests) {
                views.add(request.get(2, SECONDS));
            }
            assertEquals(views.size(), new HashSet<>(views).size());
            assertTrue(views.get(0).complete("invented"));
            assertTrue(views.get(1).completeExceptionally(new IOException("caller")));
            assertTrue(views.get(2).cancel(true));
            views.get(3).obtrudeValue("replaced");

            source.complete("source");
            for (var view : views.subList(4, views.size())) {
                assertEquals("source", view.get(2, SECONDS));
            }
            var hit = cache.get("key");
            hit.obtrudeValue("changed hit");
            assertNotSame(hit, cache.get("key"));
            assertEquals("source", cache.get("key").getNow(null));
            assertEquals(1, calls.get());
        } finally {
            start.countDown();
        }
    }

    @Test
    void thrownAndAsynchronousFailuresAreUnwrappedAndRetriable() throws Exception {
        var cause = new IOException("source");
        var wrapped = new CompletionException(new CompletionException(cause));
        List<CacheLoader<String, String>> failures = List.of(
                (key, ignored) -> { throw wrapped; },
                (key, ignored) -> CompletableFuture.failedFuture(wrapped));
        for (var failure : failures) {
            var calls = new AtomicInteger();
            try (var cache = new AsyncCacheImpl<String, String>(CONFIG, (key, owner) ->
                    calls.incrementAndGet() == 1 ? failure.load(key, owner)
                            : CompletableFuture.completedFuture("retry"))) {
                assertSame(cause, failureOf(cache.get("key")));
                assertEquals("retry", cache.get("key").get(2, SECONDS));
            }
        }
    }

    @Test
    void nullStageAndNullValueAreRetriableFailures() throws Exception {
        List<CacheLoader<String, String>> failures = List.of(
                (key, ignored) -> null,
                (key, ignored) -> CompletableFuture.completedFuture(null));
        for (var failure : failures) {
            var calls = new AtomicInteger();
            try (var cache = new AsyncCacheImpl<String, String>(CONFIG, (key, owner) ->
                    calls.incrementAndGet() == 1 ? failure.load(key, owner)
                            : CompletableFuture.completedFuture("retry"))) {
                assertInstanceOf(NullPointerException.class, failureOf(cache.get("key")));
                assertEquals("retry", cache.get("key").get(2, SECONDS));
            }
        }
    }

    @Test
    void failedRefreshPreservesBothValueAndPublicationTime() throws Exception {
        var clock = new AtomicLong();
        var calls = new AtomicInteger();
        var retry = new CompletableFuture<String>();
        try (var cache = new AsyncCacheImpl<String, String>(CONFIG, (key, ignored) -> {
            if (key.equals("barrier")) {
                return CompletableFuture.completedFuture("barrier");
            }
            return switch (calls.incrementAndGet()) {
                case 1 -> CompletableFuture.completedFuture("old");
                case 2 -> CompletableFuture.failedFuture(new IOException("refresh"));
                default -> retry;
            };
        }, clock::get)) {
            assertEquals("old", cache.get("key").get(2, SECONDS));
            clock.set(FRESH.toNanos());
            assertEquals("old", cache.get("key").getNow(null));
            cache.get("barrier").get(2, SECONDS);
            assertEquals("old", cache.get("key").getNow(null));
            clock.set(FRESH.plus(STALE).toNanos());
            var expired = cache.get("key");
            assertFalse(expired.isDone());
            retry.complete("new");
            assertEquals("new", expired.get(2, SECONDS));
            assertEquals(3, calls.get());
        }
    }

    @Test
    void queuedTimeoutRemovesTaskAndAllowsRetryBeforeWorkerIsReleased() throws Exception {
        var config = new CacheConfig(FRESH, STALE, Duration.ofMillis(300), 1, 1);
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var queuedCalls = new AtomicInteger();
        try (var cache = new AsyncCacheImpl<String, String>(config, (key, ignored) -> {
            if (key.equals("blocking")) {
                started.countDown();
                release.await();
            } else {
                queuedCalls.incrementAndGet();
            }
            return CompletableFuture.completedFuture(key);
        })) {
            var blocking = cache.get("blocking");
            assertTrue(started.await(2, SECONDS));
            var queued = cache.get("queued");
            assertInstanceOf(TimeoutException.class, failureOf(queued));
            assertInstanceOf(TimeoutException.class, failureOf(blocking));
            assertEquals(0, queuedCalls.get());

            var retry = cache.get("queued");
            assertFalse(retry.isDone());
            release.countDown();
            assertEquals("queued", retry.get(2, SECONDS));
            assertEquals(1, queuedCalls.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    void timedOutLoaderKeepsKeyUntilItsReturnedStageFinishes() throws Exception {
        var config = new CacheConfig(FRESH, STALE, Duration.ofMillis(300), 1, 8);
        var calls = new AtomicInteger();
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var late = new CompletableFuture<String>();
        try (var cache = new AsyncCacheImpl<String, String>(config, (key, ignored) -> {
            if (key.equals("barrier")) {
                return CompletableFuture.completedFuture("barrier");
            }
            if (calls.incrementAndGet() == 1) {
                started.countDown();
                release.await();
                return late;
            }
            return CompletableFuture.completedFuture("retry");
        })) {
            var first = cache.get("key");
            assertTrue(started.await(2, SECONDS));
            assertInstanceOf(TimeoutException.class, failureOf(first));
            var whileLoading = cache.get("key");
            assertTrue(whileLoading.isDone());
            assertInstanceOf(TimeoutException.class, failureOf(whileLoading));

            release.countDown();
            cache.get("barrier").get(2, SECONDS);
            var whileStagePending = cache.get("key");
            assertTrue(whileStagePending.isDone());
            assertInstanceOf(TimeoutException.class, failureOf(whileStagePending));
            assertEquals(1, calls.get());
            late.complete("discarded");

            assertEquals("retry", cache.get("key").get(2, SECONDS));
            assertEquals(2, calls.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    void refreshWithoutWaitersTimesOutAndLateResultDoesNotResetAge() throws Exception {
        var config = new CacheConfig(FRESH, STALE, Duration.ofMillis(300), 1, 8);
        var clock = new AtomicLong();
        var calls = new AtomicInteger();
        var late = new CompletableFuture<String>();
        var retry = new CompletableFuture<String>();
        try (var cache = new AsyncCacheImpl<String, String>(config, (key, ignored) -> {
            if (key.equals("witness")) {
                return new CompletableFuture<>();
            }
            return switch (calls.incrementAndGet()) {
                case 1 -> CompletableFuture.completedFuture("old");
                case 2 -> late;
                default -> retry;
            };
        }, clock::get)) {
            assertEquals("old", cache.get("key").get(2, SECONDS));
            clock.set(FRESH.toNanos());
            assertEquals("old", cache.get("key").getNow(null));
            assertInstanceOf(TimeoutException.class, failureOf(cache.get("witness")));
            late.complete("discarded");

            assertEquals("old", cache.get("key").getNow(null));
            clock.set(FRESH.plus(STALE).toNanos());
            var expired = cache.get("key");
            assertFalse(expired.isDone());
            retry.complete("new");
            assertEquals("new", expired.get(2, SECONDS));
            assertEquals(3, calls.get());
        }
    }

    @Test
    void laterWaiterUsesTheOriginalDeadline() throws Exception {
        var config = new CacheConfig(FRESH, STALE, Duration.ofMillis(800), 1, 8);
        var started = new CountDownLatch(1);
        try (var cache = new AsyncCacheImpl<String, String>(config, (key, ignored) -> {
            started.countDown();
            return new CompletableFuture<>();
        })) {
            var first = cache.get("key");
            assertTrue(started.await(2, SECONDS));
            Thread.sleep(500);
            var later = cache.get("key");
            assertInstanceOf(TimeoutException.class, failureOf(first));
            var error = assertThrows(ExecutionException.class, () -> later.get(250, MILLISECONDS));
            assertInstanceOf(TimeoutException.class, error.getCause());
        }
    }

    @Test
    void fullQueueStillServesHitsAndRejectedRefreshCanBeRetried() throws Exception {
        var config = new CacheConfig(FRESH, STALE, Duration.ofSeconds(5), 1, 1);
        var clock = new AtomicLong();
        var hotCalls = new AtomicInteger();
        var refresh = new CompletableFuture<String>();
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var cache = new AsyncCacheImpl<String, String>(config, (key, ignored) -> {
            if (key.equals("hot")) {
                return hotCalls.incrementAndGet() == 1
                        ? CompletableFuture.completedFuture("version-1") : refresh;
            }
            if (key.equals("blocking")) {
                started.countDown();
                release.await();
            }
            return CompletableFuture.completedFuture(key);
        }, clock::get)) {
            assertEquals("version-1", cache.get("hot").get(2, SECONDS));
            var blocking = cache.get("blocking");
            assertTrue(started.await(2, SECONDS));
            var queued = cache.get("queued");
            assertEquals("version-1", cache.get("hot").getNow(null));
            clock.set(FRESH.toNanos());
            assertEquals("version-1", cache.get("hot").getNow(null));
            assertInstanceOf(RejectedExecutionException.class, failureOf(cache.get("overflow")));
            assertEquals(1, hotCalls.get());

            release.countDown();
            blocking.get(2, SECONDS);
            queued.get(2, SECONDS);
            assertEquals("version-1", cache.get("hot").getNow(null));
            clock.set(FRESH.plus(STALE).toNanos());
            var refreshed = cache.get("hot");
            assertFalse(refreshed.isDone());
            refresh.complete("version-2");
            assertEquals("version-2", refreshed.get(2, SECONDS));
            assertEquals(2, hotCalls.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    void oneWorkerSupportsComposedAndCombinedDependenciesWithHashCollisions() throws Exception {
        var caller = Thread.currentThread();
        var loaderThread = new AtomicReference<Thread>();
        try (var cache = new AsyncCacheImpl<String, String>(CONFIG, (key, owner) -> {
            loaderThread.compareAndSet(null, Thread.currentThread());
            return switch (key) {
                case "Aa" -> owner.get("BB").thenCombine(owner.get("other"), (left, right) -> left + right);
                case "BB" -> owner.get("leaf").thenCompose(value ->
                        CompletableFuture.completedFuture("root:" + value));
                default -> CompletableFuture.completedFuture(key);
            };
        })) {
            assertEquals("root:leafother", cache.get("Aa").get(2, SECONDS));
            assertNotSame(caller, loaderThread.get());
            assertFalse(loaderThread.get() instanceof ForkJoinWorkerThread);
        }
    }

    @Test
    void blockedContinuationDoesNotHoldCacheLockOrDelayOtherTimeouts() throws Exception {
        var config = new CacheConfig(FRESH, STALE, Duration.ofMillis(300), 1, 8);
        var callbackStarted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var cache = new AsyncCacheImpl<String, String>(config, (key, ignored) ->
                key.equals("ready") ? CompletableFuture.completedFuture("ready") : new CompletableFuture<>())) {
            var first = cache.get("first");
            first.whenComplete((value, error) -> {
                callbackStarted.countDown();
                await(release);
            });
            var sameKey = cache.get("first");
            var otherKey = cache.get("other");
            assertTrue(callbackStarted.await(2, SECONDS));
            assertInstanceOf(TimeoutException.class, failureOf(sameKey));
            assertInstanceOf(TimeoutException.class, failureOf(otherKey));
            assertEquals("ready", cache.get("ready").get(2, SECONDS));
        } finally {
            release.countDown();
        }
    }

    @Test
    void closeInterruptsWorkerCancelsQueueAndDoesNotWaitForContinuations() throws Exception {
        var started = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var releaseLoader = new CountDownLatch(1);
        var releaseCallback = new CountDownLatch(1);
        var callbackStarted = new CountDownLatch(1);
        var queuedCalls = new AtomicInteger();
        var late = new CompletableFuture<String>();
        try (var cache = new AsyncCacheImpl<String, String>(CONFIG, (key, ignored) -> {
            if (key.equals("blocking")) {
                started.countDown();
                try {
                    releaseLoader.await();
                } catch (InterruptedException failure) {
                    interrupted.countDown();
                    Thread.currentThread().interrupt();
                }
                return late;
            }
            if (key.equals("queued")) {
                queuedCalls.incrementAndGet();
            }
            return CompletableFuture.completedFuture(key);
        })) {
            cache.get("hot").get(2, SECONDS);
            var blocking = cache.get("blocking");
            assertTrue(started.await(2, SECONDS));
            blocking.whenComplete((value, error) -> {
                callbackStarted.countDown();
                await(releaseCallback);
            });
            var queued = cache.get("queued");
            assertTimeoutPreemptively(Duration.ofSeconds(1), cache::close);
            assertInstanceOf(IllegalStateException.class, failureOf(blocking));
            assertInstanceOf(IllegalStateException.class, failureOf(queued));
            assertTrue(callbackStarted.await(2, SECONDS));
            assertTrue(interrupted.await(2, SECONDS));
            assertEquals(0, queuedCalls.get());
            late.complete("discarded");
            assertInstanceOf(IllegalStateException.class, failureOf(cache.get("hot")));
            assertThrows(NullPointerException.class, () -> cache.get(null));
            cache.close();
        } finally {
            releaseLoader.countDown();
            releaseCallback.countDown();
        }
    }

    @Test
    void constructorAndGetRejectNull() {
        CacheLoader<String, String> loader = (key, ignored) -> CompletableFuture.completedFuture(key);
        assertThrows(NullPointerException.class, () -> new AsyncCacheImpl<>(null, loader));
        assertThrows(NullPointerException.class, () -> new AsyncCacheImpl<String, String>(CONFIG, null));
        assertThrows(NullPointerException.class, () -> new AsyncCacheImpl<>(CONFIG, loader, null));
        try (var cache = new AsyncCacheImpl<>(CONFIG, loader)) {
            assertThrows(NullPointerException.class, () -> cache.get(null));
        }
    }

    private static Throwable failureOf(CompletableFuture<?> future) {
        return assertThrows(ExecutionException.class, () -> future.get(2, SECONDS)).getCause();
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, SECONDS));
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure);
        }
    }
}
