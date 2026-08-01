package devlab.sudip.kafkajava.producer;

import devlab.sudip.kafkajava.common.JsonUtil;
import devlab.sudip.kafkajava.common.Order;
import devlab.sudip.kafkajava.common.OrderItem;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.logging.Level;
import java.util.logging.Logger;

public class OrderProducer {

    private static final Logger LOGGER = Logger.getLogger(OrderProducer.class.getName());
    private static final String TOPIC = "orders";

    public static void main(String[] args) {
        KafkaProducer<String, String> producer = null;

        try {
            Properties props = new Properties();
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092,localhost:9093,localhost:9094");
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(ProducerConfig.ACKS_CONFIG, "all"); // Wait for all replicas
            props.put(ProducerConfig.RETRIES_CONFIG, 3);  // Retry 3 times on failure
            props.put(ProducerConfig.LINGER_MS_CONFIG, 5); // Batch small messages

            producer = new KafkaProducer<>(props);

            // Sample order with multiple electronics items
            List<OrderItem> items = Arrays.asList(
                    new OrderItem("P101", 2, 150.00),
                    new OrderItem("P102", 1, 250.00),
                    new OrderItem("P103", 2, 450.00),
                    new OrderItem("P104", 1, 950.00),
                    new OrderItem("P105", 2, 1500.00),
                    new OrderItem("P106", 1, 1800.00),
                    new OrderItem("P107", 1, 3499.00),
                    new OrderItem("P108", 3, 3500.00),
                    new OrderItem("P114", 2, 9500.00),
                    new OrderItem("P110", 1, 4200.00)
            );

            double totalAmount = items.stream().mapToDouble(i -> i.getPrice() * i.getQuantity()).sum();

            Order order = new Order("ORD-001", "Sudip Howlader", items, totalAmount, "PAID"); // Once run with CREATED and PAID 

            String jsonOrder;
            try {
                jsonOrder = JsonUtil.toJson(order);
            } catch (Exception e) {
                LOGGER.log(Level.SEVERE, "Failed to serialize order: " + order.getOrderId(), e);
                return;
            }


            ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, order.getOrderId(), jsonOrder);

            // Send message asynchronously with callback
            producer.send(record, (metadata, exception) -> {
                if (exception == null) {
                    LOGGER.info(String.format("✅ Order sent successfully: %s, partition: %d, offset: %d",
                            order.getOrderId(), metadata.partition(), metadata.offset()));
                } else {
                    LOGGER.log(Level.SEVERE, "❌ Failed to send order: " + order.getOrderId(), exception);
                }
            });

            // Optional: flush to ensure all messages are sent before closing
            producer.flush();

        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Unexpected error in OrderProducer", e);
        } finally {
            if (producer != null) {
                producer.close();
            }
        }
    }
}
