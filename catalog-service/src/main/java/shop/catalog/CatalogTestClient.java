package shop.catalog;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;

import java.util.Iterator;
import java.util.concurrent.TimeUnit;

public class CatalogTestClient {

    public static void main(String[] args) throws Exception {
        String host = System.getenv().getOrDefault("CATALOG_HOST", "localhost");
        int port = Integer.parseInt(System.getenv().getOrDefault("CATALOG_PORT", "9090"));

        ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        CatalogServiceGrpc.CatalogServiceBlockingStub stub = CatalogServiceGrpc.newBlockingStub(channel);

        try {
            System.out.println("--- GetProduct(p1)");
            Product p = stub.withDeadlineAfter(3, TimeUnit.SECONDS)
                    .getProduct(GetProductRequest.newBuilder().setProductId("p1").build());
            System.out.println(p.getName() + " - " + p.getPrice());

            System.out.println("--- GetProduct(zzz)");
            try {
                stub.withDeadlineAfter(3, TimeUnit.SECONDS)
                        .getProduct(GetProductRequest.newBuilder().setProductId("zzz").build());
            } catch (StatusRuntimeException e) {
                System.out.println("Error: " + e.getStatus().getCode() + " - " + e.getStatus().getDescription());
            }

            System.out.println("--- ListProducts");
            Iterator<Product> it = stub.withDeadlineAfter(10, TimeUnit.SECONDS)
                    .listProducts(ListProductsRequest.getDefaultInstance());
            while (it.hasNext()) {
                Product item = it.next();
                System.out.println(item.getId() + " | " + item.getName() + " | " + item.getPrice());
            }
        } catch (StatusRuntimeException e) {
            System.out.println("Call failed: " + e.getStatus());
        } finally {
            channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}