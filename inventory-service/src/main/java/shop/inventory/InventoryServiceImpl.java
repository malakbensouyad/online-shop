package shop.inventory;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

public class InventoryServiceImpl extends InventoryServiceGrpc.InventoryServiceImplBase {

    private final DataSource ds;

    public InventoryServiceImpl(DataSource ds) {
        this.ds = ds;
    }

    // Creates the tables and the initial stock. The advisory lock stops two replicas
    // starting at the same moment from racing on CREATE TABLE.
    public static void initSchema(DataSource ds) throws SQLException {
        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            s.execute("SELECT pg_advisory_lock(1001)");
            try {
                s.execute("CREATE TABLE IF NOT EXISTS stock ("
                        + "product_id TEXT PRIMARY KEY, quantity INT NOT NULL CHECK (quantity >= 0))");
                s.execute("CREATE TABLE IF NOT EXISTS reservations ("
                        + "order_id TEXT NOT NULL, product_id TEXT NOT NULL, quantity INT NOT NULL, "
                        + "PRIMARY KEY (order_id, product_id))");
                s.execute("INSERT INTO stock (product_id, quantity) VALUES "
                        + "('p1',10),('p2',50),('p3',20),('p4',5),('p5',30) ON CONFLICT DO NOTHING");
            } finally {
                s.execute("SELECT pg_advisory_unlock(1001)");
            }
        }
    }

    @Override
    public void checkStock(StockRequest request, StreamObserver<StockResponse> out) {
        try (Connection c = ds.getConnection()) {
            Integer qty = quantityOf(c, request.getProductId());
            if (qty == null) {
                out.onError(Status.NOT_FOUND
                        .withDescription("Unknown product: " + request.getProductId())
                        .asRuntimeException());
                return;
            }
            out.onNext(StockResponse.newBuilder()
                    .setProductId(request.getProductId()).setQuantity(qty).build());
            out.onCompleted();
        } catch (SQLException e) {
            dbError(out, e);
        }
    }

    @Override
    public void reserveStock(ReserveRequest r, StreamObserver<ReserveResponse> out) {
        System.out.println("reserveStock " + r.getOrderId() + " " + r.getProductId());
        if (r.getQuantity() <= 0 || r.getOrderId().isEmpty()) {
            out.onError(Status.INVALID_ARGUMENT
                    .withDescription("order_id is required and quantity must be > 0")
                    .asRuntimeException());
            return;
        }
        try (Connection c = ds.getConnection()) {
            c.setAutoCommit(false);
            try {
                ReserveResponse resp = doReserve(c, r);      // null = unknown product
                if (resp == null) {
                    c.rollback();
                    out.onError(Status.NOT_FOUND
                            .withDescription("Unknown product: " + r.getProductId())
                            .asRuntimeException());
                    return;
                }
                c.commit();
                out.onNext(resp);
                out.onCompleted();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
        } catch (SQLException e) {
            dbError(out, e);
        }
    }

    private static ReserveResponse doReserve(Connection c, ReserveRequest r) throws SQLException {
        // 1. Record the reservation. If it already exists, this is a retry: do nothing more.
        try (PreparedStatement ins = c.prepareStatement(
                "INSERT INTO reservations (order_id, product_id, quantity) VALUES (?, ?, ?) "
                        + "ON CONFLICT DO NOTHING")) {
            ins.setString(1, r.getOrderId());
            ins.setString(2, r.getProductId());
            ins.setInt(3, r.getQuantity());
            if (ins.executeUpdate() == 0) {
                return reply(true, "Already reserved for this order");
            }
        }
        // 2. Take the stock, atomically, only if enough is available.
        try (PreparedStatement upd = c.prepareStatement(
                "UPDATE stock SET quantity = quantity - ? WHERE product_id = ? AND quantity >= ?")) {
            upd.setInt(1, r.getQuantity());
            upd.setString(2, r.getProductId());
            upd.setInt(3, r.getQuantity());
            if (upd.executeUpdate() == 1) {
                return reply(true, "Reserved");
            }
        }
        // 3. Refused: undo the reservation row, then find out why.
        c.rollback();
        Integer available = quantityOf(c, r.getProductId());
        return available == null ? null : reply(false, "Insufficient stock: " + available + " available");
    }

    @Override
    public void releaseStock(ReserveRequest r, StreamObserver<ReserveResponse> out) {
        try (Connection c = ds.getConnection()) {
            c.setAutoCommit(false);
            try {
                Integer reserved = null;
                try (PreparedStatement del = c.prepareStatement(
                        "DELETE FROM reservations WHERE order_id = ? AND product_id = ? RETURNING quantity")) {
                    del.setString(1, r.getOrderId());
                    del.setString(2, r.getProductId());
                    try (ResultSet rs = del.executeQuery()) {
                        if (rs.next()) reserved = rs.getInt(1);
                    }
                }
                if (reserved != null) {
                    try (PreparedStatement upd = c.prepareStatement(
                            "UPDATE stock SET quantity = quantity + ? WHERE product_id = ?")) {
                        upd.setInt(1, reserved);
                        upd.setString(2, r.getProductId());
                        upd.executeUpdate();
                    }
                }
                c.commit();
                out.onNext(reply(true, reserved == null ? "Nothing to release" : "Released"));
                out.onCompleted();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
        } catch (SQLException e) {
            dbError(out, e);
        }
    }

    private static Integer quantityOf(Connection c, String productId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT quantity FROM stock WHERE product_id = ?")) {
            ps.setString(1, productId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getInt(1) : null;
            }
        }
    }

    private static void dbError(StreamObserver<?> out, SQLException e) {
        System.err.println("Database error: " + e.getMessage());
        out.onError(Status.UNAVAILABLE.withDescription("Database unavailable").asRuntimeException());
    }

    private static ReserveResponse reply(boolean success, String message) {
        return ReserveResponse.newBuilder().setSuccess(success).setMessage(message).build();
    }
}