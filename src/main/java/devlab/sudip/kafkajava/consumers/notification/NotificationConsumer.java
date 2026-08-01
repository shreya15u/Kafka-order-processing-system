package devlab.sudip.kafkajava.consumers.notification;

import devlab.sudip.kafkajava.common.JsonUtil;
import devlab.sudip.kafkajava.common.Order;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.TimeZone;
import java.util.logging.Level;
import java.util.logging.Logger;

public class NotificationConsumer {

    private static final Logger LOGGER =
            Logger.getLogger(NotificationConsumer.class.getName());

    private static final String TOPIC = "orders";
    private static final String GROUP_ID = "notification-consumer-util";

    // mail.tm inbox
    private static final String RECEIVER_EMAIL = "eaglehorse4@gmail.com";

    public static void main(String[] args) {

        Properties props = new Properties();
        TimeZone.setDefault(TimeZone.getTimeZone("Asia/Kolkata"));
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                "localhost:9092,localhost:9093,localhost:9094");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        try (KafkaConsumer<String, String> consumer =
                     new KafkaConsumer<>(props)) {

            consumer.subscribe(Collections.singletonList(TOPIC));
            LOGGER.info("📨 NotificationConsumer started...");
            LOGGER.info("JVM TimeZone = " + TimeZone.getDefault().getID());

            while (true) {
                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofSeconds(1));

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        Order order =
                                JsonUtil.fromJson(record.value(), Order.class);

                        sendOrderEmail(order);
                        consumer.commitSync();

                    } catch (Exception e) {
                        LOGGER.log(Level.SEVERE,
                                "Failed to send notification", e);
                    }
                }
            }
        }
    }

    private static void sendOrderEmail(Order order) {

        String subject = "Order " + order.getOrderId() + " Created";
        String body =
                "Hi " + order.getUser() + ",\n\n" +
                        "Your order has been created successfully.\n\n" +
                        "Order ID: " + order.getOrderId() + "\n" +
                        "Status: " + order.getStatus() + "\n\n" +
                        "Thank you!";

        EmailUtil.sendEmail(RECEIVER_EMAIL, subject, body);

        LOGGER.info("✅ Notification sent for order: "
                + order.getOrderId());
    }
}
