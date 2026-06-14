package org.threadpool;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Main {
    private static final AtomicInteger taskCounter = new AtomicInteger(0);

    public static void main(String[] args) throws InterruptedException {
        // Настройка формата логов для удобства чтения
        System.setProperty("java.util.logging.SimpleFormatter.format",
                "%1$tH:%1$tM:%1$tS %4$s: %5$s%6$s%n");

        // Создаём пул с параметрами:
        // corePoolSize=2, maxPoolSize=4, keepAliveTime=5 сек, queueSize=5,
        // minSpareThreads=1, политика отказа CallerRunsPolicy
        CustomThreadPoolExecutor executor = new CustomThreadPoolExecutor(
                2, 4, 5, TimeUnit.SECONDS, 5, 1,
                CustomThreadPoolExecutor.CALLER_RUNS_POLICY,
                new CustomThreadFactory("MyPool")
        );

        System.out.println("=== Отправляем 20 задач в пул ===");
        for (int i = 0; i < 20; i++) {
            final int taskId = i;
            Runnable task = () -> {
                int id = taskCounter.incrementAndGet();
                String name = Thread.currentThread().getName();
                System.out.println(name + " START task-" + id);
                try {
                    Thread.sleep(1000); // симуляция работы
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    System.out.println(name + " interrupted");
                }
                System.out.println(name + " FINISH task-" + id);
            };
            executor.execute(task);
            Thread.sleep(50); // небольшая пауза для наглядности
        }

        // Даём время на выполнение большей части задач
        Thread.sleep(8000);
        System.out.println("=== Вызываем shutdown() ===");
        executor.shutdown();

        // Ждём завершения всех задач
        Thread.sleep(2000);
        System.out.println("=== Демонстрация завершена ===");
    }
}
