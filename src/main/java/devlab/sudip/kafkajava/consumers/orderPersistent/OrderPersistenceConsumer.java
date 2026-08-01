package devlab.sudip.kafkajava.consumers.orderPersistent;

import devlab.sudip.kafkajava.common.JsonUtil;
import devlab.sudip.kafkajava.common.Order;
import devlab.sudip.kafkajava.db.OrderRepository;

import org.apache.kafka.clients.consumer.*;
//import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
//import java.util.Collection;
import java.util.Collections;
import java.util.Properties;
import java.util.TimeZone;
import java.util.logging.Logger;

public class OrderPersistenceConsumer {

    private static final Logger LOGGER = Logger.getLogger(OrderPersistenceConsumer.class.getName());
    private static final String TOPIC = "orders";
    private static final String GROUP_ID = "order-persistence-util";

    public static void main(String[] args) {
        Properties props = new Properties();
        TimeZone.setDefault(TimeZone.getTimeZone("Asia/Kolkata"));
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092,localhost:9093,localhost:9094");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "100");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(TOPIC));
            LOGGER.info("OrderPersistenceConsumer started...");
            LOGGER.info("JVM TimeZone = " + TimeZone.getDefault().getID());
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(5000));
                if (records.isEmpty()) {
                    continue;
                }
                try {
                    for (ConsumerRecord<String, String> record : records) {
                        try {
                            Order order = JsonUtil.fromJson(record.value(), Order.class);
                            // 1️⃣ UPSERT the order (insert or update)
                            OrderRepository.upsertOrder(order);

                            // 2️⃣ Deduct stock only if order is PAID and stock hasn't been deducted yet
                            if (order.getStatus().equals("PAID")
                                    && !OrderRepository.isStockDeducted(order.getOrderId())) {
                                OrderRepository.deductStock(order); // reduce inventory
                                OrderRepository.markStockDeducted(order.getOrderId()); // mark as deducted
                            }

                        } catch (Exception e) {
                            // Log per-message failure but do not stop batch
                            LOGGER.severe("Failed to persist order: " + record.value() + " | " + e.getMessage());
                        }
                    }
                    // Commit offsets AFTER processing the batch
                    try {
                        consumer.commitSync();
                        LOGGER.info("Offsets committed for batch of " + records.count() + " records.");
                    } catch (Exception e) {
                        LOGGER.severe("Failed to commit offsets: " + e.getMessage());
                    }

                } catch (Exception e) {
                    // Batch-level failures
                    LOGGER.severe("Batch processing failed. Offsets NOT committed. Error: " + e.getMessage());
                }
            }
        } catch (Exception e) {
            LOGGER.severe("Consumer crashed: " + e.getMessage());
        }
    }
}
