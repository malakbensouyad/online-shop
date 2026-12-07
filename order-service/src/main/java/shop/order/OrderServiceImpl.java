package shop.order;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import shop.inventory.InventoryServiceGrpc;
import shop.inventory.ReserveRequest;
import shop.inventory.ReserveResponse;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

public class OrderServiceImpl extends OrderServiceGrpc.OrderServiceImplBase {

    private static final int MAX_ATTEMPTS = 3;

    private final InventoryServiceGrpc.InventoryServiceBlockingStub inventory;
    private final long timeoutMs;
    private final DataSource ds;

    public OrderServiceImpl(InventoryServiceGrpc.InventoryServiceBlockingStub inventory,
                            long timeoutMs, DataSource ds) {
        this.inventory = inventory;
        this.timeoutMs = timeoutMs;
        this.ds = ds;
    }

    // Creates the tables. The advisory lock stops two replicas starting together from racing.
    public static void initSchema(DataSource ds) throws SQLException {
        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            s.execute("SELECT pg_advisory_lock(1002)");
            try {
                s.execute("CREATE TABLE IF NOT EXISTS orders ("
                        + "order_id TEXT PRIMARY KEY, customer_id TEXT NOT NULL, status TEXT NOT NULL, "
                        + "message TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now())");
                s.execute("CREATE INDEX IF NOT EXISTS orders_customer_idx ON orders (customer_id)");
                s.execute("CREATE TABLE IF NOT EXISTS order_items ("
                        + "order_id TEXT NOT NULL REFERENCES orders (order_id), "
                        + "product_id TEXT NOT NULL, quantity INT NOT NULL, "
                        + "PRIMARY KEY (order_id, product_id))");
            } finally {
                s.execute("SELECT pg_advisory_unlock(1002)");
            }
        }
    }

    @Override
    public void placeOrder(PlaceOrderRequest req, StreamObserver<OrderResponse> out) {
        if (req.getCustomerId().isEmpty() || req.getItemsCount() == 0) {
            out.onError(Status.INVALID_ARGUMENT
                    .withDescription("customer_id and at least one item are required")
                    .asRuntimeException());
            return;
        }

        // Merge duplicate products (reservations are keyed by order + product)
        Map<String, Integer> items = new LinkedHashMap<>();
        for (OrderItem it : req.getItemsList()) {
            if (it.getProductId().isEmpty() || it.getQuantity() <= 0) {
                out.onError(Status.INVALID_ARGUMENT
                        .withDescription("Each item needs a product_id and a quantity > 0")
                        .asRuntimeException());
                return;
            }
            items.merge(it.getProductId(), it.getQuantity(), Integer::sum);
        }

        String orderId = "ORD-" + UUID.randomUUID().toString().substring(0, 8);
        List<String> attempted = new ArrayList<>();
        String refusal = null;   // business reason, if the order is rejected

        try {
            for (Map.Entry<String, Integer> e : items.entrySet()) {
                String productId = e.getKey();
                int quantity = e.getValue();
                attempted.add(productId);
                ReserveResponse r = withRetry(() -> inventory
                        .withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS)
                        .reserveStock(reserveRequest(orderId, productId, quantity)));
                if (!r.getSuccess()) {
                    refusal = productId + ": " + r.getMessage();
                    break;
                }
            }
        } catch (StatusRuntimeException ex) {
            Status.Code code = ex.getStatus().getCode();
            if (code == Status.Code.NOT_FOUND) {
                refusal = ex.getStatus().getDescription();      // unknown product: reject
            } else {
                // technical failure (inventory down or too slow): the order was NOT placed
                rollback(orderId, attempted, items);
                out.onError(Status.UNAVAILABLE
                        .withDescription("Inventory unavailable (" + code + "), order not placed")
                        .asRuntimeException());
                return;
            }
        }

        if (refusal != null) {
            rollback(orderId, attempted, items);   // undo what was already reserved
        }

        OrderResponse response = OrderResponse.newBuilder()
                .setOrderId(orderId)
                .setCustomerId(req.getCustomerId())
                .addAllItems(toItems(items))
                .setStatus(refusal == null ? "CONFIRMED" : "REJECTED")
                .setMessage(refusal == null ? "Order confirmed" : refusal)
                .build();

        try {
            saveOrder(response);
        } catch (SQLException e) {
            System.err.println("Database error while saving " + orderId + ": " + e.getMessage());
            // Do not keep stock reserved for an order we could not record
            if (refusal == null) {
                rollback(orderId, attempted, items);
            }
            out.onError(Status.UNAVAILABLE
                    .withDescription("Order database unavailable, order not placed")
                    .asRuntimeException());
            return;
        }

        out.onNext(response);
        out.onCompleted();
    }

    private void saveOrder(OrderResponse o) throws SQLException {
        try (Connection c = ds.getConnection()) {
            c.setAutoCommit(false);
            try {
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO orders (order_id, customer_id, status, message) VALUES (?, ?, ?, ?)")) {
                    ps.setString(1, o.getOrderId());
                    ps.setString(2, o.getCustomerId());
                    ps.setString(3, o.getStatus());
                    ps.setString(4, o.getMessage());
                    ps.executeUpdate();
                }
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO order_items (order_id, product_id, quantity) VALUES (?, ?, ?)")) {
                    for (OrderItem it : o.getItemsList()) {
                        ps.setString(1, o.getOrderId());
                        ps.setString(2, it.getProductId());
                        ps.setInt(3, it.getQuantity());
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }
                c.commit();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
        }
    }

    @Override
    public void listOrders(ListOrdersRequest req, StreamObserver<OrderResponse> out) {
        String sql = "SELECT o.order_id, o.status, o.message, i.product_id, i.quantity "
                + "FROM orders o LEFT JOIN order_items i ON i.order_id = o.order_id "
                + "WHERE o.customer_id = ? ORDER BY o.created_at, o.order_id";
        Map<String, OrderResponse.Builder> result = new LinkedHashMap<>();
        try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, req.getCustomerId());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String id = rs.getString(1);
                    OrderResponse.Builder b = result.get(id);
                    if (b == null) {
                        String msg = rs.getString(3);
                        b = OrderResponse.newBuilder()
                                .setOrderId(id)
                                .setCustomerId(req.getCustomerId())
                                .setStatus(rs.getString(2))
                                .setMessage(msg == null ? "" : msg);
                        result.put(id, b);
                    }
                    String productId = rs.getString(4);
                    if (productId != null) {
                        b.addItems(OrderItem.newBuilder()
                                .setProductId(productId).setQuantity(rs.getInt(5)));
                    }
                }
            }
        } catch (SQLException e) {
            System.err.println("Database error: " + e.getMessage());
            out.onError(Status.UNAVAILABLE.withDescription("Database unavailable").asRuntimeException());
            return;
        }
        result.values().forEach(b -> out.onNext(b.build()));
        out.onCompleted();
    }

    // Undo every reservation attempted for this order (release is idempotent, so over-releasing is safe)
    private void rollback(String orderId, List<String> attempted, Map<String, Integer> items) {
        for (String productId : attempted) {
            int quantity = items.get(productId);
            try {
                withRetry(() -> inventory
                        .withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS)
                        .releaseStock(reserveRequest(orderId, productId, quantity)));
            } catch (StatusRuntimeException e) {
                // Known limitation: stock stays reserved until a reconciliation mechanism exists
                System.err.println("WARNING: could not release " + productId
                        + " for " + orderId + ": " + e.getStatus());
            }
        }
    }

    // Retries only transient failures. Safe because reserve and release are idempotent.
    private ReserveResponse withRetry(Supplier<ReserveResponse> call) {
        StatusRuntimeException last = null;
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            try {
                return call.get();
            } catch (StatusRuntimeException e) {
                Status.Code c = e.getStatus().getCode();
                if (c != Status.Code.UNAVAILABLE && c != Status.Code.DEADLINE_EXCEEDED) {
                    throw e;
                }
                last = e;
                try { Thread.sleep(200L * attempt); }
                catch (InterruptedException ie) { Thread.currentThread().interrupt(); break; }
            }
        }
        throw last;
    }

    private static ReserveRequest reserveRequest(String orderId, String productId, int qty) {
        return ReserveRequest.newBuilder()
                .setOrderId(orderId).setProductId(productId).setQuantity(qty).build();
    }

    private static List<OrderItem> toItems(Map<String, Integer> items) {
        List<OrderItem> list = new ArrayList<>();
        items.forEach((p, q) -> list.add(OrderItem.newBuilder().setProductId(p).setQuantity(q).build()));
        return list;
    }
}