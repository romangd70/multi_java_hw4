package edu.hse.concurrency.cache;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;

public class AsyncCacheImpl<K, V> implements AsyncCache<K, V> {

    private final Object lock = new Object();
    private final Map<K, Entry> entries = new HashMap<>();
    private final Set<CompletableFuture<V>> pending = ConcurrentHashMap.newKeySet();
    private final CacheLoader<K, V> loader;
    private final LongSupplier nanoTime;
    private final long freshNanos;
    private final long totalNanos;
    private final long timeoutNanos;
    private final ThreadPoolExecutor workers;
    private final ScheduledThreadPoolExecutor timer;
    private final ThreadFactory completions = Thread.ofVirtual().name("async-cache-completion-", 0).factory();
    private volatile boolean closed;

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader) {
        this(config, loader, System::nanoTime);
    }

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader, LongSupplier nanoTime) {
        Objects.requireNonNull(config, "config");
        this.loader = Objects.requireNonNull(loader, "loader");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        freshNanos = config.freshTtl().toNanos();
        totalNanos = freshNanos + config.staleTtl().toNanos();
        timeoutNanos = config.loadTimeout().toNanos();
        workers = new ThreadPoolExecutor(config.workers(), config.workers(), 0, TimeUnit.NANOSECONDS,
                new ArrayBlockingQueue<>(config.queueCapacity()),
                Thread.ofPlatform().daemon(true).name("async-cache-worker-", 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
        timer = new ScheduledThreadPoolExecutor(1,
                Thread.ofPlatform().daemon(true).name("async-cache-timer-", 0).factory());
        timer.setRemoveOnCancelPolicy(true);
        timer.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    @Override
    public CompletableFuture<V> get(K key) {
        Objects.requireNonNull(key, "key");
        synchronized (lock) {
            if (closed) {
                return CompletableFuture.failedFuture(new IllegalStateException("Cache is closed"));
            }

            Entry entry = entries.computeIfAbsent(key, ignored -> new Entry());
            boolean stale = false;
            if (entry.value != null) {
                long age = nanoTime.getAsLong() - entry.publishedAt;
                if (age < freshNanos) {
                    return CompletableFuture.completedFuture(entry.value);
                }
                stale = age < totalNanos;
            }

            Attempt attempt = entry.attempt;
            if (attempt == null) {
                attempt = new Attempt(key, entry);
                entry.attempt = attempt;
                try {
                    workers.execute(attempt);
                    Attempt scheduled = attempt;
                    long remaining = timeoutNanos - (System.nanoTime() - attempt.enqueuedAt);
                    attempt.timeout = timer.schedule(() -> expire(scheduled),
                            Math.max(0, remaining), TimeUnit.NANOSECONDS);
                } catch (RejectedExecutionException failure) {
                    attempt.finished = true;
                    workers.remove(attempt);
                    entry.attempt = null;
                    return stale ? CompletableFuture.completedFuture(entry.value)
                            : CompletableFuture.failedFuture(failure);
                }
            }

            if (stale) {
                return CompletableFuture.completedFuture(entry.value);
            }
            if (attempt.expired || attempt.deadlineReached()) {
                return CompletableFuture.failedFuture(new TimeoutException("Load timed out"));
            }

            var result = new CompletableFuture<V>();
            pending.add(result);
            attempt.waiters.add(result);
            return result;
        }
    }

    @Override
    public void close() {
        List<CompletableFuture<V>> waiters;
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            waiters = new ArrayList<>(pending);
            for (Entry entry : entries.values()) {
                if (entry.attempt != null) {
                    entry.attempt.finished = true;
                    entry.attempt.cancelTimeout();
                    entry.attempt.waiters.clear();
                }
            }
            entries.clear();
        }

        workers.shutdownNow();
        timer.shutdownNow();
        deliver(waiters, null, new IllegalStateException("Cache is closed"));
    }

    private void expire(Attempt attempt) {
        List<CompletableFuture<V>> waiters;
        synchronized (lock) {
            if (closed || attempt.finished || attempt.expired) {
                return;
            }
            waiters = expireLocked(attempt);
        }
        deliver(waiters, null, new TimeoutException("Load timed out"));
    }

    private List<CompletableFuture<V>> expireLocked(Attempt attempt) {
        attempt.expired = true;
        attempt.cancelTimeout();
        if (!attempt.started) {
            workers.remove(attempt);
            attempt.finished = true;
            attempt.entry.attempt = null;
        }
        return attempt.takeWaiters();
    }

    private void finish(Attempt attempt, V value, Throwable failure) {
        while (failure instanceof CompletionException && failure.getCause() != null) {
            failure = failure.getCause();
        }
        if (failure == null && value == null) {
            failure = new NullPointerException("Loader returned a null value");
        }

        List<CompletableFuture<V>> waiters;
        synchronized (lock) {
            if (closed || attempt.finished) {
                return;
            }
            if (attempt.expired || attempt.deadlineReached()) {
                attempt.expired = true;
                failure = new TimeoutException("Load timed out");
            } else if (failure == null) {
                attempt.entry.publishedAt = nanoTime.getAsLong();
                attempt.entry.value = value;
            }
            attempt.finished = true;
            attempt.cancelTimeout();
            attempt.entry.attempt = null;
            waiters = attempt.takeWaiters();
        }
        deliver(waiters, value, failure);
    }

    private void deliver(List<CompletableFuture<V>> waiters, V value, Throwable failure) {
        for (CompletableFuture<V> waiter : waiters) {
            if (waiter.isDone()) {
                pending.remove(waiter);
                continue;
            }
            completions.newThread(() -> {
                try {
                    if (closed) {
                        waiter.completeExceptionally(new IllegalStateException("Cache is closed"));
                    } else if (failure == null) {
                        waiter.complete(value);
                    } else {
                        waiter.completeExceptionally(failure);
                    }
                } finally {
                    pending.remove(waiter);
                }
            }).start();
        }
    }

    private final class Entry {
        private V value;
        private long publishedAt;
        private Attempt attempt;
    }

    private final class Attempt implements Runnable {
        private final K key;
        private final Entry entry;
        private final long enqueuedAt = System.nanoTime();
        private List<CompletableFuture<V>> waiters = new ArrayList<>();
        private ScheduledFuture<?> timeout;
        private boolean started;
        private boolean expired;
        private boolean finished;

        private Attempt(K key, Entry entry) {
            this.key = key;
            this.entry = entry;
        }

        private boolean deadlineReached() {
            return System.nanoTime() - enqueuedAt >= timeoutNanos;
        }

        private void cancelTimeout() {
            if (timeout != null) {
                timeout.cancel(false);
            }
        }

        private List<CompletableFuture<V>> takeWaiters() {
            List<CompletableFuture<V>> result = waiters;
            waiters = new ArrayList<>();
            return result;
        }

        @Override
        public void run() {
            List<CompletableFuture<V>> timedOut = null;
            synchronized (lock) {
                if (closed || finished) {
                    return;
                }
                if (deadlineReached()) {
                    timedOut = expireLocked(this);
                } else {
                    started = true;
                }
            }
            if (timedOut != null) {
                deliver(timedOut, null, new TimeoutException("Load timed out"));
                return;
            }

            try {
                var stage = Objects.requireNonNull(loader.load(key, AsyncCacheImpl.this),
                        "Loader returned a null stage");
                stage.whenComplete((value, failure) -> finish(this, value, failure));
            } catch (Throwable failure) {
                finish(this, null, failure);
            }
        }
    }
}
