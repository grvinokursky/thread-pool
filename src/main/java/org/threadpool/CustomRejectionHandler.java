package org.threadpool;

@FunctionalInterface
public interface CustomRejectionHandler {
    void rejectedExecution(Runnable r, CustomThreadPoolExecutor executor);
}
