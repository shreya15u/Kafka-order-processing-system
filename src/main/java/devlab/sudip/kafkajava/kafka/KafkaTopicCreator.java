package devlab.sudip.kafkajava.kafka;

/* ----------------------
 * Kafka AdminClient APIs
 * ----------------------
 * These classes allow us to:
 *  - Create topics
 *  - List topics
 *  - Delete topics
 *  - Describe cluster metadata
 *
 * AdminClient is NOT used for producing or consuming messages.
 * It is only for "Kafka administration tasks".
 */
import org.apache.kafka.clients.admin.*;    // Import Kafka AdminClient APIs
import java.util.Collections;               // For creating singleton lists
import java.util.Properties;                // To configure Kafka client settings
import java.util.Set;                       // To store existing topics names
import java.util.concurrent.ExecutionException;
import java.util.logging.Level;
import java.util.logging.Logger;

public class KafkaTopicCreator {

    /* -------------------
     * Java built-in logger
     * -------------------
     * Used instead of System.out.println or printStackTrace because:
     *  - Supports log levels (INFO, WARNING, SEVERE)
     *  - Can be redirected to files in production
     *  - Industry-standard logging approach
     */
    private static final Logger LOGGER = Logger.getLogger(KafkaTopicCreator.class.getName());

    public static void main(String[] args) {

        /* -----------------
         * Properties object
         * -----------------
         * Kafka clients (Producer, Consumer, AdminClient)
         * are configured using "key-value" properties.
        */
        Properties props = new Properties();

        /* ------------------------
         * BOOTSTRAP_SERVERS_CONFIG
         * ------------------------
         * This tells the AdminClient:
         *  - Where the Kafka cluster is
         *  - Initial brokers to connect to
         *
         * Multiple brokers are provided for:
         *  - Fault tolerance
         *  - High availability
         * Even if one broker is down, Kafka can still connect via others.
         */
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092,localhost:9093,localhost:9094");


        /* -------------------------
         * REQUEST_TIMEOUT_MS_CONFIG
         * -------------------------
         * Maximum time (in ms) the client waits
         * for a response from Kafka.
         *
         * Prevents the app from hanging forever
         * if the broker is slow or unreachable.
        */
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");

        /* -----------------------------
         * DEFAULT_API_TIMEOUT_MS_CONFIG
         * -----------------------------
         * Upper bound timeout for all AdminClient APIs.
         *
         * Acts as a global safety net for admin operations.
        */
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "5000");

        /* ------------------
         * Try-with-resources
         * ------------------
         * Ensures AdminClient is:
         *  - Properly closed
         *  - Network connections are released
         *  - No resource leaks
        */
        try (AdminClient admin = AdminClient.create(props)) {

            /* -----------------
             * ListTopicsOptions
             * -----------------
             * By default, Kafka hides internal topics
             * like __consumer_offsets.
             *
             * listInternal(true) ensures we fetch
             * ALL topics if needed.
            */
            ListTopicsOptions options = new ListTopicsOptions().listInternal(true);
            /* ---------------------
             * Fetch existing topics
             * ---------------------
             * admin.listTopics() returns a Future.
             * .get() blocks until Kafka responds.
             *
             * Result: Set<String> of topic names
            */
            Set<String> existingTopics = admin.listTopics(options).names().get();

            /* ----------------------------------------
             * Iterate over application-defined topics
             * ----------------------------------------
             * TopicRegistry.TOPICS is assumed to be:
             *  - Central place where all topics are defined
             *  - Helps avoid duplication
             *  - Easy maintenance
            */
            for (TopicDefinition topicDef : TopicRegistry.TOPICS) {
                // Final variable ensures: Safe usage & Immutable inside loop
                final String topicName = topicDef.name();

                /* ----------------------------
                 * Check if topic already exists
                 * -----------------------------
                 * Kafka throws an error if we try
                 * to create an existing topic.
                 *
                 * This makes the operation idempotent.
                */
                if (existingTopics.contains(topicName)) {
                    LOGGER.info("⚠️ Topic '" + topicName + "' already exists. Skipping creation.");
                    continue;
                }

                /* ----------------
                 * NewTopic object
                 * ----------------
                 * Represents a topic to be created.
                 *
                 * Parameters:
                 *  - Topic name
                 *  - Number of partitions
                 *  - Replication factor
                */
                NewTopic topic = new NewTopic(
                        topicDef.name(),
                        topicDef.partitions(),
                        topicDef.replicas()
                );

                /* -----------------------------
                 * Create topic (blocking call)
                 * -----------------------------
                 * admin.createTopics(...) returns a Future.
                 * .all().get() blocks until:
                 *  - Topic is created successfully
                 *  - OR an exception is thrown
                 *
                 * This guarantees correctness.
                */
                admin.createTopics(Collections.singletonList(topic)).all().get();
                LOGGER.info("✅ Topic '" + topicName + "' created successfully.");
            }

        } catch (ExecutionException e) {
            LOGGER.log(Level.SEVERE, "Error executing admin operation", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOGGER.log(Level.SEVERE, "Thread interrupted", e);
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Unexpected error", e);
        }
    }
}
