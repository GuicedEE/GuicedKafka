// SPDX-License-Identifier: Apache-2.0
package com.guicedee.kafka.implementations;

import com.guicedee.client.services.lifecycle.IGuicePreDestroy;
import io.vertx.core.Context;
import io.vertx.core.Future;
import lombok.extern.log4j.Log4j2;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** Drains owned Kafka clients before the Vert.x executors they use are shut down. */
@Log4j2
public class KafkaPreDestroy implements IGuicePreDestroy<KafkaPreDestroy> {
    @Override
    public void onDestroy() {
        if (Context.isOnEventLoopThread()) {
            throw new IllegalStateException("Kafka shutdown must run off the Vert.x event loop");
        }
        var seen = Collections.newSetFromMap(new IdentityHashMap<Object, Boolean>());
        var closing = new ArrayList<Future<?>>();
        KafkaPostStartup.getTopicConsumers().values().forEach(c -> closeOnce(c, c::close, seen, closing));
        KafkaModule.getPackageConsumers().values().forEach(c -> closeOnce(c, c::close, seen, closing));
        KafkaModule.getPackageProducers().values().forEach(c -> closeOnce(c, c::close, seen, closing));
        KafkaModule.getAdminClients().values().forEach(c -> closeOnce(c, c::close, seen, closing));
        KafkaPostStartup.getAdminClients().values().forEach(c -> closeOnce(c, c::close, seen, closing));
        try {
            Future.join(closing).toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
            log.info("Kafka shutdown complete.");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while closing Kafka clients", interrupted);
        } catch (Exception failure) {
            throw new IllegalStateException("Could not close all Kafka clients before Vert.x shutdown", failure);
        } finally {
            KafkaPostStartup.getTopicConsumers().clear();
            KafkaModule.getPackageConsumers().clear();
            KafkaModule.getPackageProducers().clear();
            KafkaModule.getAdminClients().clear();
            KafkaPostStartup.getAdminClients().clear();
            KafkaPreStartup.clearDiscovery();
        }
    }

    private static void closeOnce(
            Object client, Supplier<Future<Void>> close, Set<Object> seen, List<Future<?>> closing) {
        if (seen.add(client)) {
            try {
                closing.add(close.get());
            } catch (RuntimeException failure) {
                closing.add(Future.failedFuture(failure));
            }
        }
    }

    @Override
    public Integer sortOrder() {
        return Integer.MAX_VALUE - 1000; // Kotlin drains at MAX-2000; Vert.x closes at MAX-200.
    }
}
