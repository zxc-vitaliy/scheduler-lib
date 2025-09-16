package ru.sberbank.dttk.scheduler.lib.consume;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.sberbank.dttk.scheduler.lib.feign.TaskClient;
import ru.sberbank.dttk.scheduler.lib.util.BackoffPolicy;
import ru.sberbank.dttk.schedulerlib.openapi.model.*;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class TaskSubscriber implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(TaskSubscriber.class);

    private final TaskClient api;
    private final String workerId;
    private final int batchSize;
    private final int leaseTtlSec;
    private final int concurrency;
    private final BackoffPolicy pollBackoff;
    private final TaskHandler handler;
    private final List<String> taskTypes;

    private volatile ExecutorService workers;
    private volatile ScheduledExecutorService scheduler;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicInteger inFlight = new AtomicInteger(0);
    private volatile CompletableFuture<Void> completion = new CompletableFuture<>();

    public TaskSubscriber(TaskClient api,
                          String workerId,
                          int batchSize,
                          int leaseTtlSec,
                          int concurrency,
                          BackoffPolicy pollBackoff,
                          TaskHandler handler) {
        this(api, workerId, batchSize, leaseTtlSec, concurrency, pollBackoff, handler, null);
    }

    public TaskSubscriber(TaskClient api,
                          String workerId,
                          int batchSize,
                          int leaseTtlSec,
                          int concurrency,
                          BackoffPolicy pollBackoff,
                          TaskHandler handler,
                          List<String> taskTypesOverride) {
        this.api = api;
        this.workerId = workerId;
        this.batchSize = batchSize;
        this.leaseTtlSec = leaseTtlSec;
        this.concurrency = concurrency;
        this.pollBackoff = pollBackoff;
        this.handler = handler;
        List<String> fromHandler = Optional.ofNullable(handler.subscribedTypes()).orElse(List.of());
        this.taskTypes = (taskTypesOverride != null && !taskTypesOverride.isEmpty()) ? taskTypesOverride : fromHandler;
    }

    public void startManually() {
        if (!running.compareAndSet(false, true)) return;
        ensureExecutors();
        completion = new CompletableFuture<>();
        scheduler.execute(() -> pollLoop(false));
    }

    public CompletableFuture<Void> startUntilDrained() {
        if (!running.compareAndSet(false, true)) return completion;
        ensureExecutors();
        completion = new CompletableFuture<>();
        scheduler.execute(() -> pollLoop(true));
        return completion;
    }

    private void ensureExecutors() {
        if (workers == null || workers.isShutdown() || workers.isTerminated()) {
            workers = Executors.newFixedThreadPool(concurrency, r -> {
                Thread t = new Thread(r, "dttk-subscriber-worker");
                t.setDaemon(true);
                return t;
            });
        }
        if (scheduler == null || scheduler.isShutdown() || scheduler.isTerminated()) {
            scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "dttk-subscriber-poller");
                t.setDaemon(true);
                return t;
            });
        }
    }

    private void pollLoop(boolean autoStopWhenDrained) {
        int emptyAttempts = 0;
        try {
            while (running.get()) {
                try {
                    LeaseRequest req = new LeaseRequest()
                            .workerId(workerId)
                            .batchSize(batchSize)
                            .leaseTtlSec(leaseTtlSec);
                    if (taskTypes != null && !taskTypes.isEmpty()) {
                        req = req.filter(new LeaseFilterDto().type(taskTypes));
                    }
                    LeaseResponse lease = api.lease(req);
                    List<TaskDto> items = lease.getItems();
                    Boolean blockedExists = lease.getBlockedExists();
                    boolean drainedNow = (items == null || items.isEmpty()) && (blockedExists == null || !blockedExists);
                    if (drainedNow && autoStopWhenDrained) {
                        waitInFlightFinish();
                        log.info("Queue drained (blockedExists=false), stopping subscriber.");
                        stopInternals();
                        break;
                    }
                    if (items == null || items.isEmpty()) {
                        emptyAttempts++;
                        Duration sleep = pollBackoff.compute(emptyAttempts);
                        sleepQuietly(sleep);
                        continue;
                    }
                    emptyAttempts = 0;
                    for (TaskDto t : items) {
                        inFlight.incrementAndGet();
                        workers.submit(() -> {
                            try {
                                processOne(t);
                            } finally {
                                inFlight.decrementAndGet();
                            }
                        });
                    }
                } catch (Exception e) {
                    log.warn("lease failed; backing off", e);
                    emptyAttempts++;
                    sleepQuietly(pollBackoff.compute(emptyAttempts));
                }
            }
        } catch (Throwable t) {
            completion.completeExceptionally(t);
            throw t;
        } finally {
            completion.complete(null);
        }
    }

    private void processOne(TaskDto task) {
        try {
            TaskHandler.Result r = handler.handle(task);
            if (r == null || r.ok()) {
                AckRequest ack = new AckRequest()
                        .workerId(workerId)
                        .items(List.of(new AckItemDto()
                                .taskId(task.getTaskId())
                                .leaseId(task.getLeaseId())));
                api.ack(ack);
            } else {
                NackRequest nack = new NackRequest()
                        .workerId(workerId)
                        .items(List.of(new NackItemDto()
                                .taskId(task.getTaskId())
                                .leaseId(task.getLeaseId())
                                .errorCode(Optional.ofNullable(r.errorCode()).orElse("UNKNOWN"))
                                .errorMessage(r.errorMessage())));
                api.nack(nack);
            }
        } catch (Exception ex) {
            try {
                NackRequest nack = new NackRequest()
                        .workerId(workerId)
                        .items(List.of(new NackItemDto()
                                .taskId(task.getTaskId())
                                .leaseId(task.getLeaseId())
                                .errorCode("RUNTIME")
                                .errorMessage(ex.getClass().getSimpleName() + ": " + ex.getMessage())));
                api.nack(nack);
            } catch (Exception nested) {
                log.error("nack failed for task {}", task.getTaskId(), nested);
            }
        }
    }

    private void waitInFlightFinish() {
        while (inFlight.get() > 0) {
            sleepQuietly(Duration.ofMillis(50));
        }
    }

    private static void sleepQuietly(Duration d) {
        try {
            TimeUnit.MILLISECONDS.sleep(Math.max(1, d.toMillis()));
        } catch (InterruptedException ignored) {
        }
    }

    private void stopInternals() {
        running.set(false);
        if (scheduler != null) {
            scheduler.shutdownNow();
            try {
                scheduler.awaitTermination(10, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) { }
            scheduler = null;
        }
        if (workers != null) {
            workers.shutdown();
            try {
                workers.awaitTermination(30, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) { }
            workers = null;
        }
    }

    @Override
    public void close() {
        stopInternals();
        completion.complete(null);
    }
}
