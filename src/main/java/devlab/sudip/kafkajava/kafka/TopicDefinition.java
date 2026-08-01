package devlab.sudip.kafkajava.kafka;

/**
 * Immutable Kafka topic definition.
 */
public record TopicDefinition(
        String name,
        int partitions,
        short replicas
) {}
