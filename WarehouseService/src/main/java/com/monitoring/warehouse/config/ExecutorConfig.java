package com.monitoring.warehouse.config;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import com.fasterxml.uuid.Generators;
import com.fasterxml.uuid.impl.TimeBasedEpochGenerator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

@Configuration
public class ExecutorConfig {

    /** D22: blocking JPA work runs on virtual threads, never on the Netty event loop. */
    @Bean(destroyMethod = "close")
    public ExecutorService virtualThreadExecutor() {
        return Executors.newVirtualThreadPerTaskExecutor();
    }

    /** D22: Reactor view of the virtual-thread executor, used with subscribeOn(...). */
    @Bean(destroyMethod = "dispose")
    public Scheduler blockingScheduler(ExecutorService virtualThreadExecutor) {
        return Schedulers.fromExecutorService(virtualThreadExecutor, "jpa-virtual");
    }

    /** D17: UUID v7 (time-ordered) generator from java-uuid-generator. Thread-safe. */
    @Bean
    public TimeBasedEpochGenerator uuidV7Generator() {
        return Generators.timeBasedEpochGenerator();
    }
}
