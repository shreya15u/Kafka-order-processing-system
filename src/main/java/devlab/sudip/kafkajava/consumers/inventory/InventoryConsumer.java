// package devlab.sudip.kafkajava.consumers.inventory;

// import devlab.sudip.kafkajava.common.JsonUtil;
// import devlab.sudip.kafkajava.common.Order;
// import devlab.sudip.kafkajava.common.OrderItem;
// import devlab.sudip.kafkajava.db.DBConnection;

// import org.apache.kafka.clients.consumer.ConsumerConfig;
// import org.apache.kafka.clients.consumer.ConsumerRecords;
// import org.apache.kafka.clients.consumer.KafkaConsumer;
// import org.apache.kafka.clients.consumer.ConsumerRecord;
// import org.apache.kafka.common.serialization.StringDeserializer;

// import java.io.InputStream;
// import java.nio.charset.StandardCharsets;
// import java.sql.Connection;
// import java.sql.PreparedStatement;
// import java.util.Collections;
// import java.util.Properties;
// import java.util.TimeZone;
// import java.util.logging.Level;
// import java.util.logging.Logger;

// public class InventoryConsumer {

//     private static final Logger LOGGER = Logger.getLogger(InventoryConsumer.class.getName());
//     private static final String TOPIC = "orders";
//     private static final String GROUP_ID = "inventory-consumer-util";

//     private static String loadSQL(String filename) {
//         try (InputStream is = InventoryConsumer.class.getResourceAsStream("/sql/" + filename)) {
//             if (is == null) throw new RuntimeException("SQL file not found: " + filename);
//             return new String(is.readAllBytes(), StandardCharsets.UTF_8);
//         } catch (Exception e) {
//             throw new RuntimeException("Failed to load SQL file: " + filename, e);
//         }
//     }

//     private static final String UPDATE_INVENTORY_SQL = loadSQL("update_inventory.sql");

//     public static void main(String[] args) {
//         Properties props = new Properties();
//         TimeZone.setDefault(TimeZone.getTimeZone("Asia/Kolkata"));
//         props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092,localhost:9093,localhost:9094");
//         props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
//         props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
//         props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
//         props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // read from beginning if no offset
//         props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");   // manual commit

//         try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
//             consumer.subscribe(Collections.singletonList(TOPIC));
//             LOGGER.info("InventoryConsumer started. Listening for orders...");
//             LOGGER.info("JVM TimeZone = " + TimeZone.getDefault().getID());

//             while (true) {
//                 ConsumerRecords<String, String> records = consumer.poll(java.time.Duration.ofMillis(1000));
//                 for (ConsumerRecord<String, String> record : records) {
//                     try {
//                         Order order = JsonUtil.fromJson(record.value(), Order.class);
//                         updateInventory(order);
//                         // commit offset after successful processing
//                         consumer.commitSync();
//                     } catch (Exception e) {
//                         LOGGER.log(Level.SEVERE, "Failed to process record: " + record.value(), e);
//                         // optionally continue, don't crash consumer
//                     }
//                 }
//             }

//         } catch (Exception e) {
//             LOGGER.log(Level.SEVERE, "Kafka consumer failed", e);
//         }
//     }

//     private static void updateInventory(Order order) {
//         try (Connection conn = DBConnection.getConnection()) {
//             for (OrderItem item : order.getItems()) {
//                 try (PreparedStatement stmt = conn.prepareStatement(UPDATE_INVENTORY_SQL)) {
//                     stmt.setInt(1, item.getQuantity());
//                     stmt.setString(2, item.getProductId());
//                     int rows = stmt.executeUpdate();
//                     if (rows > 0) {
//                         LOGGER.info("✅ Inventory updated for product: " + item.getProductId() +
//                                 ", quantity reduced by: " + item.getQuantity());
//                     } else {
//                         LOGGER.warning("⚠️ Product not found in inventory: " + item.getProductId());
//                     }
//                 }
//             }
//         } catch (Exception e) {
//             LOGGER.log(Level.SEVERE, "Failed to update inventory for order: " + order.getOrderId(), e);
//         }
//     }
// }
