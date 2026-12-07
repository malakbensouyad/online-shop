package shop.catalog;

import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import java.util.LinkedHashMap;
import java.util.Map;

public class CatalogServiceImpl extends CatalogServiceGrpc.CatalogServiceImplBase {

    private final Map<String, Product> products = new LinkedHashMap<>();
    // optional pause between streamed items, to see streaming happen
    private final long streamDelayMs =
            Long.parseLong(System.getenv().getOrDefault("STREAM_DELAY_MS", "0"));

    public CatalogServiceImpl() {
        add("p1", "Laptop 15\"", "Lightweight laptop, 16 GB RAM", 799.99, "computers");
        add("p2", "Wireless Mouse", "Ergonomic, USB receiver", 24.50, "accessories");
        add("p3", "Mechanical Keyboard", "Blue switches, AZERTY", 79.00, "accessories");
        add("p4", "27\" Monitor", "QHD IPS display", 249.90, "computers");
        add("p5", "USB-C Hub", "7 ports, HDMI + SD reader", 39.99, "accessories");
    }

    private void add(String id, String name, String desc, double price, String category) {
        products.put(id, Product.newBuilder()
                .setId(id).setName(name).setDescription(desc)
                .setPrice(price).setCategory(category).build());
    }

    // Unary
    @Override
    public void getProduct(GetProductRequest request, StreamObserver<Product> responseObserver) {
        Product p = products.get(request.getProductId());
        if (p == null) {
            responseObserver.onError(Status.NOT_FOUND
                    .withDescription("Product not found: " + request.getProductId())
                    .asRuntimeException());
            return;
        }
        responseObserver.onNext(p);
        responseObserver.onCompleted();
    }

    // Server streaming
    @Override
    public void listProducts(ListProductsRequest request, StreamObserver<Product> responseObserver) {
        ServerCallStreamObserver<Product> out = (ServerCallStreamObserver<Product>) responseObserver;
        for (Product p : products.values()) {
            if (out.isCancelled()) {          // client gave up: stop working
                return;
            }
            out.onNext(p);
            if (streamDelayMs > 0) {
                try { Thread.sleep(streamDelayMs); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
            }
        }
        out.onCompleted();
    }
}