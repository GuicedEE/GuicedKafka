// SPDX-License-Identifier: Apache-2.0
package com.guicedee.kafka.test;

import com.guicedee.kafka.implementations.KafkaModule;
import com.guicedee.kafka.implementations.KafkaPreDestroy;
import io.vertx.core.Promise;
import io.vertx.kafka.client.producer.KafkaProducer;
import org.junit.jupiter.api.Test;
import java.lang.reflect.Proxy;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class KafkaShutdownTest {
    @Test
    void reportsCloseFailureAfterWaitingForTheOtherClients() throws Exception {
        var pending = Promise.<Void>promise();
        var started = new CountDownLatch(1);
        for (var name : java.util.List.of("failed", "pending")) {
            @SuppressWarnings("unchecked")
            var client = (KafkaProducer<String, String>) Proxy.newProxyInstance(
                    KafkaProducer.class.getClassLoader(),
                    new Class<?>[] {KafkaProducer.class},
                    (proxy, method, args) -> {
                        if (!method.getName().equals("close"))
                            throw new UnsupportedOperationException(method.getName());
                        if (name.equals("failed")) return io.vertx.core.Future.failedFuture("close failed");
                        started.countDown();
                        return pending.future();
                    });
            KafkaModule.getPackageProducers().put(name, client);
        }
        var shutdown = CompletableFuture.runAsync(() -> new KafkaPreDestroy().onDestroy());
        try {
            assertTrue(started.await(5, TimeUnit.SECONDS));
            assertFalse(shutdown.isDone());
            pending.complete();
            var error = assertThrows(ExecutionException.class, () -> shutdown.get(5, TimeUnit.SECONDS));
            assertInstanceOf(IllegalStateException.class, error.getCause());
            assertTrue(KafkaModule.getPackageProducers().isEmpty());
        } finally {
            pending.tryComplete();
        }
    }

    @Test
    void waitsForClientClosureAndClosesSharedClientsOnlyOnce() throws Exception {
        var closed = Promise.<Void>promise();
        var started = new CountDownLatch(1);
        var calls = new AtomicInteger();
        @SuppressWarnings("unchecked")
        var producer = (KafkaProducer<String, String>) Proxy.newProxyInstance(
                KafkaProducer.class.getClassLoader(), new Class<?>[] {KafkaProducer.class}, (proxy, method, args) -> {
                    if (method.getName().equals("close")) {
                        calls.incrementAndGet();
                        started.countDown();
                        return closed.future();
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        KafkaModule.getPackageProducers().put("first", producer);
        KafkaModule.getPackageProducers().put("second", producer);
        var shutdown = CompletableFuture.runAsync(() -> new KafkaPreDestroy().onDestroy());
        try {
            assertTrue(started.await(5, TimeUnit.SECONDS));
            assertFalse(shutdown.isDone(), "Shutdown returned before the pending close completed");
            closed.complete();
            shutdown.get(5, TimeUnit.SECONDS);
            assertEquals(1, calls.get());
            assertTrue(KafkaModule.getPackageProducers().isEmpty());
            assertDoesNotThrow(() -> new KafkaPreDestroy().onDestroy());
        } finally {
            closed.tryComplete();
            shutdown.get(5, TimeUnit.SECONDS);
        }
    }
}
