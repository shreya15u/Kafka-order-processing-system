package devlab.sudip.kafkajava.consumers.audit;

import devlab.sudip.kafkajava.common.JsonUtil;
import devlab.sudip.kafkajava.common.Order;
import devlab.sudip.kafkajava.db.DBConnection;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.Collections;
import java.util.Properties;
import java.util.TimeZone;
import java.util.logging.Level;
import java.util.logging.Logger;

public class AuditConsumer {

    private static final Logger LOGGER = Logger.getLogger(AuditConsumer.class.getName());
    private static final String TOPIC = "orders";
    private static final String GROUP_ID = "audit-consumer-util";

    // Load SQL dynamically from resources/sql/insert_audit.sql
    private static String loadSQL(String filename) {
        try (InputStream is = AuditConsumer.class.getResourceAsStream("/sql/" + filename)) {
            if (is == null) throw new RuntimeException("SQL file not found: " + filename);
            return new String(is.readAllBytes(), StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new RuntimeException("Failed to load SQL file: " + filename, e);
        }
    }

    private static final String INSERT_AUDIT_SQL = loadSQL("insert_audit.sql");

    public static void main(String[] args) {
        Properties props = new Properties();
        TimeZone.setDefault(TimeZone.getTimeZone("Asia/Kolkata"));
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092,localhost:9093,localhost:9094");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"); // manual commit

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(TOPIC));
            LOGGER.info("AuditConsumer started. Listening for orders...");
            LOGGER.info("JVM TimeZone = " + TimeZone.getDefault().getID());

            while (true) {
                ConsumerRecords<String, String> records =
                        consumer.poll(java.time.Duration.ofMillis(1000));

                if (records.isEmpty()) continue;

                try {
                    for (ConsumerRecord<String, String> record : records) {
                        Order order = JsonUtil.fromJson(record.value(), Order.class);
                        insertAudit(order, record.value());
                    }

                    // commit ONLY after all records succeed
                    consumer.commitSync();
                    LOGGER.info("Offsets committed successfully");

                } catch (Exception e) {
                    LOGGER.log(Level.SEVERE, "Audit processing failed. Offsets NOT committed.", e);
                }
            }

        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Kafka consumer failed", e);
        }
    }

    private static void insertAudit(Order order, String rawJson) {
        try (Connection conn = DBConnection.getConnection();
             PreparedStatement stmt = conn.prepareStatement(INSERT_AUDIT_SQL)) {

            stmt.setString(1, order.getOrderId());
            stmt.setString(2, order.getUser());
            stmt.setString(3, order.getStatus());
            // IMPORTANT: JSONB handling
            stmt.setObject(4, rawJson, java.sql.Types.OTHER);

            stmt.executeUpdate();

            LOGGER.info("✅ Audit record inserted for order: " + order.getOrderId());

        } catch (Exception e) {
            throw new RuntimeException(e); // rethrow to stop commit
        }
    }

}
