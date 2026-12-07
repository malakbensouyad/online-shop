package shop.payment;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;

import java.util.concurrent.TimeUnit;

public class PaymentTestClient {

    static PaymentServiceGrpc.PaymentServiceBlockingStub stub;

    public static void main(String[] args) throws Exception {
        String host = System.getenv().getOrDefault("PAYMENT_HOST", "localhost");
        int port = Integer.parseInt(System.getenv().getOrDefault("PAYMENT_PORT", "9093"));
        ManagedChannel ch = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
        stub = PaymentServiceGrpc.newBlockingStub(ch);
        try {
            pay("o1", 100);      // Payment accepted
            pay("o1", 100);      // Already paid (no double charge)
            pay("o2", 5000);     // declined: above the limit
            pay("o3", 0);        // INVALID_ARGUMENT
            refund("o1");        // Refunded
            refund("o1");        // Already refunded
            refund("o9");        // Nothing to refund
        } finally {
            ch.shutdown().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    static void pay(String orderId, double amount) {
        System.out.println("Pay(" + orderId + ", " + amount + ")");
        try {
            PayResponse r = stub.withDeadlineAfter(3, TimeUnit.SECONDS).pay(
                    PayRequest.newBuilder().setOrderId(orderId).setCustomerId("alice").setAmount(amount).build());
            System.out.println("   -> success=" + r.getSuccess() + ", " + r.getMessage());
        } catch (StatusRuntimeException e) {
            System.out.println("   -> Error: " + e.getStatus().getCode() + " - " + e.getStatus().getDescription());
        }
    }

    static void refund(String orderId) {
        System.out.println("Refund(" + orderId + ")");
        try {
            RefundResponse r = stub.withDeadlineAfter(3, TimeUnit.SECONDS).refund(
                    RefundRequest.newBuilder().setOrderId(orderId).build());
            System.out.println("   -> success=" + r.getSuccess() + ", " + r.getMessage());
        } catch (StatusRuntimeException e) {
            System.out.println("   -> Error: " + e.getStatus().getCode() + " - " + e.getStatus().getDescription());
        }
    }
}