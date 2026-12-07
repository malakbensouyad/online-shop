package shop.inventory;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;

import java.util.concurrent.TimeUnit;

public class InventoryTestClient {

    static InventoryServiceGrpc.InventoryServiceBlockingStub stub;

    public static void main(String[] args) throws Exception {
        String host = System.getenv().getOrDefault("INVENTORY_HOST", "localhost");
        int port = Integer.parseInt(System.getenv().getOrDefault("INVENTORY_PORT", "9091"));

        ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
        stub = InventoryServiceGrpc.newBlockingStub(channel);

        try {
            check("p1");                       // 10
            reserve("o1", "p1", 3);            // Reserved
            reserve("o1", "p1", 3);            // retry -> Already reserved (stock unchanged)
            check("p1");                       // 7
            reserve("o2", "p1", 100);          // Insufficient stock
            release("o1", "p1", 3);            // Released
            release("o1", "p1", 3);            // retry -> Nothing to release
            check("p1");                       // back to 10
            check("zzz");                      // NOT_FOUND
        } catch (StatusRuntimeException e) {
            System.out.println("   -> Error: " + e.getStatus().getCode() + " - " + e.getStatus().getDescription());
        } finally {
            channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    static void check(String productId) {
        System.out.println("CheckStock(" + productId + ")");
        try {
            StockResponse r = stub.withDeadlineAfter(3, TimeUnit.SECONDS)
                    .checkStock(StockRequest.newBuilder().setProductId(productId).build());
            System.out.println("   -> quantity = " + r.getQuantity());
        } catch (StatusRuntimeException e) {
            System.out.println("   -> Error: " + e.getStatus().getCode() + " - " + e.getStatus().getDescription());
        }
    }

    static void reserve(String orderId, String productId, int qty) {
        System.out.println("ReserveStock(" + orderId + ", " + productId + ", " + qty + ")");
        ReserveResponse r = stub.withDeadlineAfter(3, TimeUnit.SECONDS).reserveStock(request(orderId, productId, qty));
        System.out.println("   -> success=" + r.getSuccess() + ", " + r.getMessage());
    }

    static void release(String orderId, String productId, int qty) {
        System.out.println("ReleaseStock(" + orderId + ", " + productId + ", " + qty + ")");
        ReserveResponse r = stub.withDeadlineAfter(3, TimeUnit.SECONDS).releaseStock(request(orderId, productId, qty));
        System.out.println("   -> success=" + r.getSuccess() + ", " + r.getMessage());
    }

    static ReserveRequest request(String orderId, String productId, int qty) {
        return ReserveRequest.newBuilder()
                .setOrderId(orderId).setProductId(productId).setQuantity(qty).build();
    }
}