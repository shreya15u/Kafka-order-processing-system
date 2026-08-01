package devlab.sudip.kafkajava.kafka;

import java.util.List;

/**
 * Central registry for Kafka topic definitions.
 * Topics are created idempotently during environment setup.
 */
public final class TopicRegistry {

    private TopicRegistry() {
        // prevent instantiation
    }

    public static final List<TopicDefinition> TOPICS = List.of(
            new TopicDefinition("orders", 3, (short) 3),
            new TopicDefinition("payments-events", 3, (short) 3),
            new TopicDefinition("inventory-quantum", 3, (short) 3),
            new TopicDefinition("event-surge", 3, (short) 2)
    );
}