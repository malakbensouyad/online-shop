package shop.catalog;

import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.util.concurrent.TimeUnit;

public class CatalogServer {

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(System.getenv().getOrDefault("PORT", "9090"));

        Server server = ServerBuilder.forPort(port)
                .addService(new CatalogServiceImpl())
                .build()
                .start();

        System.out.println("Catalog service listening on port " + port);

        // Kubernetes sends SIGTERM before killing a pod: finish in-flight calls cleanly
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down catalog service...");
            server.shutdown();
            try {
                if (!server.awaitTermination(10, TimeUnit.SECONDS)) {
                    server.shutdownNow();
                }
            } catch (InterruptedException e) {
                server.shutdownNow();
            }
        }));

        server.awaitTermination();
    }
}