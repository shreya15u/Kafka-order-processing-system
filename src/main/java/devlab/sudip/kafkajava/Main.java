package devlab.sudip.kafkajava;

public class Main {
    public static void main(String[] args) {
        System.out.println("""
        Kafka Order Processing System

        Run the following individually:
        - OrderProducer
        - OrderPersistenceConsumer
        - InventoryConsumer
        - AuditConsumer
        - NotificationConsumer

        Kafka & PostgreSQL must be running via Docker.
        """);
    }
}