package org.threadpool;

import java.util.concurrent.Executor;
import java.util.concurrent.Future;

public interface CustomExecutor extends Executor {
    void execute(Runnable command);
    <T> Future<T> submit(java.util.concurrent.Callable<T> callable);
    void shutdown();
    void shutdownNow();
}