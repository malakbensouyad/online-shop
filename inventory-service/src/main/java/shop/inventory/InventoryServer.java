package shop.inventory;

import com.zaxxer.hikari.HikariDataSource;
import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.util.concurrent.TimeUnit;

public class InventoryServer {

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(System.getenv().getOrDefault("PORT", "9091"));

        HikariDataSource ds = Db.connect();          // waits for PostgreSQL
        InventoryServiceImpl.initSchema(ds);

        Server server = ServerBuilder.forPort(port)
                .addService(new InventoryServiceImpl(ds))
                .build()
                .start();

        System.out.println("Inventory service listening on port " + port);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down inventory service...");
            server.shutdown();
            try {
                if (!server.awaitTermination(10, TimeUnit.SECONDS)) {
                    server.shutdownNow();
                }
            } catch (InterruptedException e) {
                server.shutdownNow();
            }
            ds.close();
        }));

        server.awaitTermination();
    }
}