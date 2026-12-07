package shop.order;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import shop.inventory.InventoryServiceGrpc;
import shop.inventory.StockRequest;

import java.util.Iterator;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class OrderTestClient {

    static OrderServiceGrpc.OrderServiceBlockingStub orders;
    static InventoryServiceGrpc.InventoryServiceBlockingStub inventory;

    public static void main(String[] args) throws Exception {
        ManagedChannel oc = ManagedChannelBuilder.forAddress("localhost", 9092).usePlaintext().build();
        ManagedChannel ic = ManagedChannelBuilder.forAddress("localhost", 9091).usePlaintext().build();
        orders = OrderServiceGrpc.newBlockingStub(oc);
        inventory = InventoryServiceGrpc.newBlockingStub(ic);

        try {
            System.out.println("Initial stock p1 = " + stock("p1"));

            System.out.println("\n1) Valid order: p1 x2 + p2 x1");
            place("alice", item("p1", 2), item("p2", 1));
            System.out.println("   stock p1 = " + stock("p1") + " (expected 8)");

            System.out.println("\n2) Second item lacks stock: p1 x1 + p4 x100");
            place("alice", item("p1", 1), item("p4", 100));
            System.out.println("   stock p1 = " + stock("p1") + " (expected 8: rollback worked)");

            System.out.println("\n3) Unknown product: p1 x1 + zzz x1");
            place("alice", item("p1", 1), item("zzz", 1));
            System.out.println("   stock p1 = " + stock("p1") + " (expected 8)");

            System.out.println("\n4) Order of another customer");
            place("bob", item("p3", 1));

            System.out.println("\n5) ListOrders(alice)");
            Iterator<OrderResponse> it = orders.withDeadlineAfter(5, TimeUnit.SECONDS)
                    .listOrders(ListOrdersRequest.newBuilder().setCustomerId("alice").build());
            while (it.hasNext()) {
                OrderResponse o = it.next();
                System.out.println("   " + o.getOrderId() + " | " + o.getStatus() + " | " + o.getMessage());
            }
        } finally {
            oc.shutdown().awaitTermination(5, TimeUnit.SECONDS);
            ic.shutdown().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    static OrderItem item(String productId, int qty) {
        return OrderItem.newBuilder().setProductId(productId).setQuantity(qty).build();
    }

    static void place(String customer, OrderItem... items) {
        try {
            OrderResponse r = orders.withDeadlineAfter(10, TimeUnit.SECONDS).placeOrder(
                    PlaceOrderRequest.newBuilder().setCustomerId(customer).addAllItems(List.of(items)).build());
            System.out.println("   " + r.getOrderId() + " -> " + r.getStatus() + ": " + r.getMessage());
        } catch (StatusRuntimeException e) {
            System.out.println("   Error: " + e.getStatus().getCode() + " - " + e.getStatus().getDescription());
        }
    }

    static int stock(String productId) {
        return inventory.withDeadlineAfter(3, TimeUnit.SECONDS)
                .checkStock(StockRequest.newBuilder().setProductId(productId).build()).getQuantity();
    }
}