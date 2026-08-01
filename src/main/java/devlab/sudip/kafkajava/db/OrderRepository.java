package devlab.sudip.kafkajava.db;

import devlab.sudip.kafkajava.common.Order;
import devlab.sudip.kafkajava.common.OrderItem;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.logging.Level;
import java.util.logging.Logger;

public class OrderRepository {

    private static final Logger LOGGER = Logger.getLogger(OrderRepository.class.getName());

    // Load SQL dynamically from resources/sql/insert_order.sql
    private static String loadSQL(String filename) {
        try (InputStream is = OrderRepository.class.getResourceAsStream("/sql/" + filename)) {
            if (is == null)
                throw new RuntimeException("SQL file not found: " + filename);
            return new String(is.readAllBytes(), StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new RuntimeException("Failed to load SQL file: " + filename, e);
        }
    }

    // private static final String INSERT_ORDER_SQL = loadSQL("insert_order.sql");

    // ********* OPTIONAL
    // public static void saveOrder(Order order) {
    // try (Connection conn = DBConnection.getConnection();
    // PreparedStatement stmt = conn.prepareStatement(INSERT_ORDER_SQL)) {

    // stmt.setString(1, order.getOrderId());
    // stmt.setString(2, order.getUser());
    // stmt.setDouble(3, order.getAmount());
    // stmt.setString(4, order.getStatus());

    // stmt.executeUpdate();

    // LOGGER.info("✅ Order saved successfully: " + order.getOrderId());

    // } catch (SQLException e) {
    // LOGGER.log(Level.SEVERE,
    // "❌ Failed to save order: " + order.getOrderId(), e);
    // }
    // }

    /**
     * Check if an order already exists in the database
     * 
     * **** OPTIONAL
     */
    // public static boolean exists(String orderId) {
    // String sql = "SELECT 1 FROM orders WHERE id = ? LIMIT 1";

    // try (Connection conn = DBConnection.getConnection();
    // PreparedStatement stmt = conn.prepareStatement(sql)) {

    // stmt.setString(1, orderId);
    // try (ResultSet rs = stmt.executeQuery()) {
    // // if (rs.next()) {
    // // return rs.getInt(1) > 0;
    // // }
    // return rs.next(); // true if a row exists
    // }

    // } catch (SQLException e) {
    // LOGGER.log(Level.SEVERE, "❌ Failed to check existence for order: " + orderId,
    // e);
    // }

    // return false; // assume not exists if error occurs
    // }

    private static final String UPSERT_ORDER_SQL = loadSQL("upsert_order.sql");

    /**
     * Insert or update order safely (Kafka-idempotent)
     */
    public static void upsertOrder(Order order) {
        try (Connection conn = DBConnection.getConnection();
                PreparedStatement stmt = conn.prepareStatement(UPSERT_ORDER_SQL)) {

            stmt.setString(1, order.getOrderId());
            stmt.setString(2, order.getUser());
            stmt.setDouble(3, order.getAmount());
            stmt.setString(4, order.getStatus());

            stmt.executeUpdate();
            LOGGER.info("✅ Order upserted: " + order.getOrderId());

        } catch (SQLException e) {
            LOGGER.log(Level.SEVERE,
                    "❌ Failed to upsert order: " + order.getOrderId(), e);
        }
    }

    /**
     * Check if stock has already been deducted for this order
     */
    public static boolean isStockDeducted(String orderId) {
        String sql = "SELECT stock_deducted FROM orders WHERE id = ?";
        try (Connection conn = DBConnection.getConnection();
                PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, orderId);
            try (ResultSet rs = stmt.executeQuery()) {
                return rs.next() && rs.getBoolean("stock_deducted");
            }
        } catch (SQLException e) {
            LOGGER.severe("❌ Failed to check stock status for order " + orderId);
            return false; // safe fallback
        }
    }

    /**
     * Mark stock as deducted after reducing inventory
     */
    public static void markStockDeducted(String orderId) {
        String sql = "UPDATE orders SET stock_deducted = true WHERE id = ?";
        try (Connection conn = DBConnection.getConnection();
                PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, orderId);
            stmt.executeUpdate();
        } catch (SQLException e) {
            LOGGER.severe("❌ Failed to mark stock deducted for order " + orderId);
        }
    }

    /**
     * Reduce inventory quantities for order items
     */
    public static void deductStock(Order order) {
        String sql = "UPDATE inventory SET quantity = quantity - ? WHERE product_id = ?";
        try (Connection conn = DBConnection.getConnection()) {
            // loop through each item in the order
            for (OrderItem item : order.getItems()) {
                try (PreparedStatement stmt = conn.prepareStatement(sql)) {
                    stmt.setInt(1, item.getQuantity());
                    stmt.setString(2, item.getProductId());
                    int updated = stmt.executeUpdate();
                    if (updated > 0) {
                        LOGGER.info("🔻 Deducted " + item.getQuantity() + " from " + item.getProductId());
                    } else {
                        LOGGER.warning("⚠️ Product not found for deduction: " + item.getProductId());
                    }
                }
            }
        } catch (SQLException e) {
            LOGGER.severe("❌ Failed to deduct stock for order " + order.getOrderId());
        }
    }

}
