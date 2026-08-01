package devlab.sudip.kafkajava.common;

import java.util.List;

public class Order {
    private String orderId;
    private String user;
    private List<OrderItem> items; // List of products in this order
    private double amount;         // total order amount
    private String status;

    public Order() {}

    public Order(String orderId, String user, List<OrderItem> items, double amount, String status) {
        this.orderId = orderId;
        this.user = user;
        this.items = items;
        this.amount = amount;
        this.status = status;
    }

    // Getters
    public String getOrderId() { return orderId; }
    public String getUser() { return user; }
    public List<OrderItem> getItems() { return items; }
    public double getAmount() { return amount; }
    public String getStatus() { return status; }

    // Setters
    public void setOrderId(String orderId) { this.orderId = orderId; }
    public void setUser(String user) { this.user = user; }
    public void setItems(List<OrderItem> items) { this.items = items; }
    public void setAmount(double amount) { this.amount = amount; }
    public void setStatus(String status) { this.status = status; }

    @Override
    public String toString() {
        return "Order{" +
                "orderId='" + orderId + '\'' +
                ", user='" + user + '\'' +
                ", items=" + items +
                ", amount=" + amount +
                ", status='" + status + '\'' +
                '}';
    }
}
