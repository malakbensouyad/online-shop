package shop.payment;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;

public class PaymentServiceImpl extends PaymentServiceGrpc.PaymentServiceImplBase {

    // orderId -> PAID | DECLINED | REFUNDED  (in memory: a limitation, see the report)
    private final Map<String, String> status = new ConcurrentHashMap<>();
    private final Random random = new Random();

    private final double limit = Double.parseDouble(env("PAYMENT_LIMIT", "1000"));
    private final double errorRate = Double.parseDouble(env("ERROR_RATE", "0"));
    private final long delayMs = Long.parseLong(env("DELAY_MS", "0"));

    private static String env(String k, String d) {
        return System.getenv().getOrDefault(k, d);
    }

    @Override
    public void pay(PayRequest r, StreamObserver<PayResponse> out) {
        System.out.println("pay " + r.getOrderId() + " " + r.getAmount());
        simulateDelay();

        if (errorRate > 0 && random.nextDouble() < errorRate) {
            // simulated technical failure: the caller may retry
            out.onError(Status.UNAVAILABLE
                    .withDescription("Payment gateway temporarily unavailable")
                    .asRuntimeException());
            return;
        }
        if (r.getOrderId().isEmpty() || r.getAmount() <= 0) {
            out.onError(Status.INVALID_ARGUMENT
                    .withDescription("order_id is required and amount must be > 0")
                    .asRuntimeException());
            return;
        }

        // Idempotent: the first outcome for an order is the one that counts
        String outcome = r.getAmount() > limit ? "DECLINED" : "PAID";
        String previous = status.putIfAbsent(r.getOrderId(), outcome);
        String result = previous != null ? previous : outcome;
        boolean already = previous != null;

        PayResponse.Builder b = PayResponse.newBuilder().setPaymentId("PAY-" + r.getOrderId());
        if (result.equals("DECLINED")) {
            b.setSuccess(false).setMessage("Payment declined: amount exceeds the limit of " + limit);
        } else {
            b.setSuccess(true).setMessage(already ? "Already paid" : "Payment accepted");
        }
        out.onNext(b.build());
        out.onCompleted();
    }

    @Override
    public void refund(RefundRequest r, StreamObserver<RefundResponse> out) {
        System.out.println("refund " + r.getOrderId());
        simulateDelay();

        String message;
        if (status.replace(r.getOrderId(), "PAID", "REFUNDED")) {
            message = "Refunded";
        } else if ("REFUNDED".equals(status.get(r.getOrderId()))) {
            message = "Already refunded";
        } else {
            message = "Nothing to refund";
        }
        out.onNext(RefundResponse.newBuilder().setSuccess(true).setMessage(message).build());
        out.onCompleted();
    }

    private void simulateDelay() {
        if (delayMs > 0) {
            try { Thread.sleep(delayMs); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
    }
}