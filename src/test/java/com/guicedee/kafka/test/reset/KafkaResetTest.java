// SPDX-License-Identifier: Apache-2.0
package com.guicedee.kafka.test.reset;

import com.google.inject.Key;
import com.google.inject.name.Names;
import com.guicedee.client.IGuiceContext;
import com.guicedee.client.services.IGuiceDiscovery;
import com.guicedee.kafka.KafkaConnectionOptions;
import com.guicedee.kafka.KafkaTopicConsumer;
import com.guicedee.kafka.KafkaTopicDefinition;
import com.guicedee.kafka.KafkaTopicPublisher;
import com.guicedee.kafka.implementations.KafkaModule;
import com.guicedee.kafka.implementations.KafkaPostStartup;
import com.guicedee.kafka.implementations.KafkaPreStartup;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.kafka.admin.KafkaAdminClient;
import io.vertx.kafka.admin.NewTopic;
import io.vertx.kafka.client.consumer.KafkaConsumer;
import io.vertx.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.kafka.client.producer.KafkaProducer;
import io.vertx.kafka.client.producer.KafkaProducerRecord;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Tag("integration")
public class KafkaResetTest {
    private static final LinkedBlockingQueue<String> RECEIVED = new LinkedBlockingQueue<>();
    private static final String ENABLED = "GUICEDEE_KAFKA_RESET_FIXTURE";
    private static final String TOPIC = "KAFKA_RESET_TOPIC_TOPIC_NAME";
    private static final String GROUP = "KAFKA_RESET_CONNECTION_GROUP_ID";

    @Test
    void sameProcessResetReplacesTopicAndGroup() throws Exception {
        var image = DockerImageName.parse("apache/kafka:4.2.2@sha256:1213eb3943d551e5ed1fca7a4e109001cee35770b66a02a0c37a8964efe09b69")
                .asCompatibleSubstituteFor("apache/kafka");
        try (var broker = new KafkaContainer(image)) {
            broker.start();
            var observerVertx = Vertx.vertx();
            var admin = KafkaAdminClient.create(observerVertx, Map.of("bootstrap.servers", broker.getBootstrapServers()));
            Map<String, String> properties = new HashMap<>();
            var context = IGuiceContext.instance();
            // Caller-owned clients that Guice never sees: they must survive both destroys untouched.
            var callerReceived = new LinkedBlockingQueue<String>();
            var callerConsumer = KafkaConsumer.<String, String>create(observerVertx, Map.of(
                    "bootstrap.servers", broker.getBootstrapServers(),
                    "group.id", "caller-group",
                    "auto.offset.reset", "earliest",
                    "key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer",
                    "value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer"));
            var callerProducer = KafkaProducer.<String, String>create(observerVertx, Map.of(
                    "bootstrap.servers", broker.getBootstrapServers(),
                    "key.serializer", "org.apache.kafka.common.serialization.StringSerializer",
                    "value.serializer", "org.apache.kafka.common.serialization.StringSerializer"));
            try {
                set(properties, "GUICEDEE_DISCOVERY_MODE", "spi");
                set(properties, ENABLED, "true");
                set(properties, TOPIC, "reset-a");
                set(properties, GROUP, "reset-group-a");
                set(properties, "KAFKA_RESET_CONNECTION_BOOTSTRAP_SERVERS", broker.getBootstrapServers());
                await(admin.createTopics(List.of(new NewTopic("reset-a", 1, (short) 1),
                        new NewTopic("reset-b", 1, (short) 1), new NewTopic("reset-caller", 1, (short) 1))));
                callerConsumer.handler(record -> callerReceived.offer(record.value()));
                await(callerConsumer.subscribe("reset-caller"));
                waitForMembers(admin, "caller-group", 1);

                var first = start(context);
                waitForMembers(admin, "reset-group-a", 1);
                send(first.getInstance(publisher("reset-a")), "reset-a", "message-a");
                context.destroy();
                waitForMembers(admin, "reset-group-a", 0);
                waitForMembers(admin, "caller-group", 1);
                assertClean();

                System.setProperty(TOPIC, "reset-b");
                System.setProperty(GROUP, "reset-group-b");
                var second = start(context);
                assertNotSame(first, second);
                assertNull(second.getExistingBinding(publisher("reset-a")));
                assertEquals(Set.of("reset-b"), KafkaPostStartup.getTopicConsumers().keySet());
                waitForMembers(admin, "reset-group-b", 1);
                send(second.getInstance(publisher("reset-b")), "reset-b", "message-b");
                context.destroy();
                waitForMembers(admin, "reset-group-b", 0);
                waitForMembers(admin, "caller-group", 1);
                assertClean();
                // The caller-owned producer and consumer still work after both teardowns.
                await(callerProducer.send(KafkaProducerRecord.create("reset-caller", "key", "caller-after")));
                assertEquals("caller-after", callerReceived.poll(15, TimeUnit.SECONDS));
                assertNull(callerReceived.poll(500, TimeUnit.MILLISECONDS));

                set(properties, "KAFKA_RESET_CONNECTION_KEY_DESERIALIZER", "invalid.fixture.Deserializer");
                var failed = assertThrows(RuntimeException.class, () -> start(context));
                Throwable cause = failed;
                while (cause.getCause() != null) cause = cause.getCause();
                assertTrue(cause.getMessage().contains("invalid.fixture.Deserializer"), failed.toString());
                assertTrue(context.existingInjector().isEmpty());
                assertClean();

                System.setProperty(ENABLED, "false");
                var disabled = start(context);
                assertNull(disabled.getExistingBinding(publisher("reset-a")));
                assertNull(disabled.getExistingBinding(publisher("reset-b")));
                assertClean();
                System.out.println("KAFKA_RESET_OK A=1 B=1 afterDestroy=0 disabled=0");
            } finally {
                try {
                    context.destroy();
                } finally {
                    properties.forEach((key, value) -> {
                        if (value == null) System.clearProperty(key);
                        else System.setProperty(key, value);
                    });
                    RECEIVED.clear();
                    try {
                        await(callerProducer.close());
                        await(callerConsumer.close());
                        await(admin.close());
                    } finally {
                        await(observerVertx.close());
                    }
                }
            }
        }
    }

    private static void assertClean() {
        assertTrue(KafkaPostStartup.getTopicConsumers().isEmpty());
        assertTrue(KafkaModule.getPackageProducers().isEmpty());
        assertTrue(KafkaModule.getPackageConsumers().isEmpty());
        assertTrue(KafkaModule.getAdminClients().isEmpty());
        assertTrue(KafkaPostStartup.getAdminClients().isEmpty());
        assertTrue(KafkaPreStartup.getPackageKafkaConnections().isEmpty());
        assertTrue(KafkaPreStartup.getTopicConnectionNames().isEmpty());
    }

    private static Key<KafkaTopicPublisher> publisher(String topic) {
        return Key.get(KafkaTopicPublisher.class, Names.named(topic));
    }

    private static com.google.inject.Injector start(IGuiceContext context) throws Exception {
        IGuiceContext.registerModule(KafkaResetTest.class);
        var injector = context.inject();
        await(context.getLoadingFinished());
        return injector;
    }

    private static void send(KafkaTopicPublisher publisher, String topic, String message) throws Exception {
        await(publisher.send("key", message));
        assertEquals(topic + ":" + message, RECEIVED.poll(15, TimeUnit.SECONDS));
        assertNull(RECEIVED.poll(500, TimeUnit.MILLISECONDS), "Unexpected duplicate delivery in the fixture");
    }

    private static void waitForMembers(KafkaAdminClient admin, String group, int expected) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        int count;
        do {
            try {
                count = await(admin.describeConsumerGroups(List.of(group))).get(group).getMembers().size();
            } catch (ExecutionException failure) {
                if (!(failure.getCause() instanceof GroupIdNotFoundException)) throw failure;
                count = 0;
            }
            if (count == expected) return;
            Thread.sleep(100);
        } while (System.nanoTime() < deadline);
        assertEquals(expected, count, group);
    }

    private static void set(Map<String, String> original, String key, String value) {
        original.put(key, System.setProperty(key, value));
    }

    private static <T> T await(Future<T> future) throws Exception {
        return future.toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS);
    }

    @KafkaConnectionOptions(value = "reset-connection", requestTimeoutMs = 5000)
    public static class Connection {}

    @KafkaTopicDefinition("reset-topic")
    public static class Handler implements KafkaTopicConsumer<String, String> {
        @Override
        public void consume(KafkaConsumerRecord<String, String> record) {
            RECEIVED.offer(record.topic() + ":" + record.value());
        }
    }

    public static class Fixture implements IGuiceDiscovery<Fixture> {
        @Override
        public List<Class<?>> classes() {
            return Boolean.getBoolean(ENABLED) ? List.of(Connection.class, Handler.class) : List.of();
        }
    }
}
