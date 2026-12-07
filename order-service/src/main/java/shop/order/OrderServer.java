package shop.order;

import com.zaxxer.hikari.HikariDataSource;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import shop.inventory.InventoryServiceGrpc;

import java.util.concurrent.TimeUnit;

public class OrderServer {

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(System.getenv().getOrDefault("PORT", "9092"));
        String invHost = System.getenv().getOrDefault("INVENTORY_HOST", "localhost");
        int invPort = Integer.parseInt(System.getenv().getOrDefault("INVENTORY_PORT", "9091"));
        long timeoutMs = Long.parseLong(System.getenv().getOrDefault("CALL_TIMEOUT_MS", "2000"));

        HikariDataSource ds = Db.connect();          // waits for PostgreSQL
        OrderServiceImpl.initSchema(ds);

        ManagedChannel inventoryChannel = ManagedChannelBuilder
                .forTarget("dns:///" + invHost + ":" + invPort)
                .defaultLoadBalancingPolicy("round_robin")
                .usePlaintext()
                .build();

        Server server = ServerBuilder.forPort(port)
                .addService(new OrderServiceImpl(
                        InventoryServiceGrpc.newBlockingStub(inventoryChannel), timeoutMs, ds))
                .build()
                .start();

        System.out.println("Order service on port " + port
                + " -> inventory at " + invHost + ":" + invPort);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down order service...");
            server.shutdown();
            try {
                if (!server.awaitTermination(10, TimeUnit.SECONDS)) server.shutdownNow();
                inventoryChannel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                server.shutdownNow();
            }
            ds.close();
        }));

        server.awaitTermination();
    }
}