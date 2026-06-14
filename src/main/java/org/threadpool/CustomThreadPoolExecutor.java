package org.threadpool;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

public class CustomThreadPoolExecutor implements CustomExecutor {
    private static final Logger LOG = Logger.getLogger(CustomThreadPoolExecutor.class.getName());

    private final int corePoolSize;
    private final int maxPoolSize;
    private final long keepAliveTimeNanos;
    private final int queueSize;
    private final int minSpareThreads;

    // Список всех рабочих потоков и соответствующих им очередей
    private final CopyOnWriteArrayList<Worker> workers = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<BlockingQueue<Runnable>> taskQueues = new CopyOnWriteArrayList<>();

    private final AtomicInteger roundRobinIndex = new AtomicInteger(0);
    private final AtomicInteger idleWorkerCount = new AtomicInteger(0);
    private final ReentrantLock shutdownLock = new ReentrantLock();
    private volatile boolean isShutdown = false;

    private final CustomRejectionHandler rejectionHandler;
    private final ThreadFactory threadFactory;

    // Предопределённые политики отказа
    public static final CustomRejectionHandler ABORT_POLICY = (r, e) -> {
        throw new RejectedExecutionException("Task " + r + " rejected from " + e);
    };
    public static final CustomRejectionHandler CALLER_RUNS_POLICY = (r, e) -> {
        if (!e.isShutdown()) {
            r.run();
        }
    };
    public static final CustomRejectionHandler DISCARD_POLICY = (r, e) -> {};

    public CustomThreadPoolExecutor(int corePoolSize, int maxPoolSize,
                                    long keepAliveTime, TimeUnit unit,
                                    int queueSize, int minSpareThreads) {
        this(corePoolSize, maxPoolSize, keepAliveTime, unit, queueSize, minSpareThreads,
                ABORT_POLICY, Executors.defaultThreadFactory());
    }

    public CustomThreadPoolExecutor(int corePoolSize, int maxPoolSize,
                                    long keepAliveTime, TimeUnit unit,
                                    int queueSize, int minSpareThreads,
                                    CustomRejectionHandler rejectionHandler,
                                    ThreadFactory threadFactory) {
        if (corePoolSize <= 0 || maxPoolSize < corePoolSize || queueSize <= 0 || minSpareThreads <= 0)
            throw new IllegalArgumentException();
        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.keepAliveTimeNanos = unit.toNanos(keepAliveTime);
        this.queueSize = queueSize;
        this.minSpareThreads = minSpareThreads;
        this.rejectionHandler = rejectionHandler;
        this.threadFactory = threadFactory;

        // Запускаем core потоки
        for (int i = 0; i < corePoolSize; i++) {
            addWorker();
        }
    }

    public boolean isShutdown() {
        return isShutdown;
    }

    /**
     * Создаёт новый рабочий поток с новой очередью.
     */
    private void addWorker() {
        BlockingQueue<Runnable> queue = new ArrayBlockingQueue<>(queueSize);
        Worker worker = new Worker(queue);
        workers.add(worker);
        taskQueues.add(queue);
        Thread t = threadFactory.newThread(worker);
        worker.setThread(t);
        t.start();
        idleWorkerCount.incrementAndGet();
        LOG.fine(() -> "[Pool] Added new worker, total workers: " + workers.size());
    }

    /**
     * Удаляет рабочий поток и его очередь (предполагается, что очередь пуста).
     */
    private void removeWorker(Worker worker, BlockingQueue<Runnable> queue) {
        workers.remove(worker);
        taskQueues.remove(queue);
        idleWorkerCount.decrementAndGet();
        LOG.fine(() -> "[Pool] Removed worker, remaining workers: " + workers.size());
    }

    @Override
    public void execute(Runnable command) {
        if (isShutdown) {
            rejectionHandler.rejectedExecution(command, this);
            return;
        }

        List<BlockingQueue<Runnable>> queues = taskQueues;
        if (queues.isEmpty()) {
            rejectionHandler.rejectedExecution(command, this);
            return;
        }

        // Round Robin выбор очереди
        int index = roundRobinIndex.getAndIncrement() % queues.size();
        BlockingQueue<Runnable> selectedQueue = queues.get(index);
        boolean offered = selectedQueue.offer(command);

        if (!offered) {
            rejectionHandler.rejectedExecution(command, this);
            LOG.warning(() -> "[Rejected] Task " + command + " rejected (queue full)");
        } else {
            LOG.info(() -> "[Pool] Task accepted into queue #" + index + ": " + command);
        }

        // Поддержка minSpareThreads: создаём новый поток, если свободных меньше порога
        if (idleWorkerCount.get() < minSpareThreads && workers.size() < maxPoolSize) {
            shutdownLock.lock();
            try {
                if (!isShutdown && idleWorkerCount.get() < minSpareThreads && workers.size() < maxPoolSize) {
                    addWorker();
                    LOG.info("[Pool] Created new worker due to minSpareThreads");
                }
            } finally {
                shutdownLock.unlock();
            }
        }
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        FutureTask<T> futureTask = new FutureTask<>(callable);
        execute(futureTask);
        return futureTask;
    }

    @Override
    public void shutdown() {
        shutdownLock.lock();
        try {
            if (isShutdown) return;
            isShutdown = true;
            LOG.info("[Pool] Shutdown initiated");
            for (Worker w : workers) {
                w.interrupt();
            }
        } finally {
            shutdownLock.unlock();
        }
    }

    @Override
    public void shutdownNow() {
        shutdownLock.lock();
        try {
            if (isShutdown) return;
            isShutdown = true;
            LOG.info("[Pool] ShutdownNow initiated");
            for (Worker w : workers) {
                w.interrupt();
            }
            // Собираем и очищаем все оставшиеся задачи
            List<Runnable> remaining = new ArrayList<>();
            for (BlockingQueue<Runnable> q : taskQueues) {
                remaining.addAll(q);
                q.clear();
            }
            LOG.warning(() -> "[Pool] Remaining tasks discarded: " + remaining.size());
        } finally {
            shutdownLock.unlock();
        }
    }

    /**
     * Рабочий поток, обрабатывающий задачи из своей очереди.
     */
    private class Worker implements Runnable {
        private final BlockingQueue<Runnable> queue;
        private volatile Thread thread;

        Worker(BlockingQueue<Runnable> queue) {
            this.queue = queue;
        }

        void setThread(Thread t) {
            this.thread = t;
        }

        void interrupt() {
            if (thread != null) {
                thread.interrupt();
            }
        }

        @Override
        public void run() {
            LOG.info("[Worker] " + Thread.currentThread().getName() + " started");
            while (!isShutdown || !queue.isEmpty()) {
                try {
                    Runnable task;
                    boolean isAboveCore = workers.size() > corePoolSize;
                    if (isAboveCore) {
                        // Для потоков сверх core используем poll с таймаутом
                        task = queue.poll(keepAliveTimeNanos, TimeUnit.NANOSECONDS);
                        if (task == null) {
                            // Таймаут наступил, очередь пуста → можно завершаться
                            if (workers.size() > corePoolSize && queue.isEmpty()) {
                                LOG.info("[Worker] " + Thread.currentThread().getName() + " idle timeout, stopping.");
                                break;
                            }
                            continue;
                        }
                    } else {
                        // Core-потоки блокируются бесконечно
                        task = queue.take();
                    }

                    // Выполнение задачи
                    idleWorkerCount.decrementAndGet();
                    LOG.info(() -> "[Worker] " + Thread.currentThread().getName() + " executes " + task);
                    try {
                        task.run();
                    } catch (Exception e) {
                        LOG.log(Level.WARNING, "[Worker] Exception in task", e);
                    }
                    idleWorkerCount.incrementAndGet();

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            removeWorker(this, queue);
            LOG.info("[Worker] " + Thread.currentThread().getName() + " terminated.");
        }
    }
}
