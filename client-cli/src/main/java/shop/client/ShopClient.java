package shop.client;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import shop.catalog.CatalogServiceGrpc;
import shop.catalog.GetProductRequest;
import shop.catalog.ListProductsRequest;
import shop.catalog.Product;
import shop.inventory.InventoryServiceGrpc;
import shop.inventory.StockRequest;
import shop.order.ListOrdersRequest;
import shop.order.OrderItem;
import shop.order.OrderResponse;
import shop.order.OrderServiceGrpc;
import shop.order.PlaceOrderRequest;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Scanner;
import java.util.concurrent.TimeUnit;

public class ShopClient {

    private static final long TIMEOUT_S = 5;

    private static CatalogServiceGrpc.CatalogServiceBlockingStub catalog;
    private static InventoryServiceGrpc.InventoryServiceBlockingStub inventory;
    private static OrderServiceGrpc.OrderServiceBlockingStub orders;

    public static void main(String[] args) throws Exception {
        ManagedChannel catalogCh = channel("CATALOG", 9090);
        ManagedChannel inventoryCh = channel("INVENTORY", 9091);
        ManagedChannel orderCh = channel("ORDER", 9092);

        catalog = CatalogServiceGrpc.newBlockingStub(catalogCh);
        inventory = InventoryServiceGrpc.newBlockingStub(inventoryCh);
        orders = OrderServiceGrpc.newBlockingStub(orderCh);

        try {
            if (args.length > 0) {
                execute(args);                       // one-shot mode
            } else {
                interactive();                       // interactive mode
            }
        } finally {
            for (ManagedChannel ch : List.of(catalogCh, inventoryCh, orderCh)) {
                ch.shutdown().awaitTermination(3, TimeUnit.SECONDS);
            }
        }
    }

    // Address of each service comes from the environment: no address hard-coded in the logic
    private static ManagedChannel channel(String name, int defaultPort) {
        String host = System.getenv().getOrDefault(name + "_HOST", "localhost");
        int port = Integer.parseInt(System.getenv().getOrDefault(name + "_PORT", String.valueOf(defaultPort)));
        return ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
    }

    private static void interactive() {
        System.out.println("Online shop client. Type 'help' for commands, 'quit' to exit.");
        Scanner in = new Scanner(System.in);
        while (true) {
            System.out.print("shop> ");
            if (!in.hasNextLine()) break;
            String line = in.nextLine().trim();
            if (line.isEmpty()) continue;
            if (line.equals("quit") || line.equals("exit")) break;
            execute(line.split("\\s+"));
        }
    }

    private static void execute(String[] t) {
        try {
            switch (t[0]) {
                case "help" -> help();
                case "products" -> listProducts();
                case "product" -> { need(t, 2, "product <id>"); showProduct(t[1]); }
                case "stock" -> { need(t, 2, "stock <id>"); showStock(t[1]); }
                case "order" -> { need(t, 3, "order <customer> <productId:qty> ..."); placeOrder(t); }
                case "orders" -> { need(t, 2, "orders <customer>"); listOrders(t[1]); }
                default -> System.out.println("Unknown command '" + t[0] + "'. Type 'help'.");
            }
        } catch (IllegalArgumentException e) {
            System.out.println("Usage error: " + e.getMessage());
        } catch (StatusRuntimeException e) {
            printError(e);
        }
    }

    private static void help() {
        System.out.println("""
                Commands:
                  products                              list all products (server streaming)
                  product <id>                          show one product
                  stock <id>                            show the stock of a product
                  order <customer> <id:qty> [<id:qty>]  place an order, e.g. order alice p1:2 p2:1
                  orders <customer>                     list the orders of a customer (streaming)
                  quit                                  exit""");
    }

    private static void listProducts() {
        Iterator<Product> it = catalog.withDeadlineAfter(TIMEOUT_S, TimeUnit.SECONDS)
                .listProducts(ListProductsRequest.getDefaultInstance());
        System.out.printf("%-5s %-22s %10s  %s%n", "ID", "NAME", "PRICE", "CATEGORY");
        while (it.hasNext()) {
            Product p = it.next();
            System.out.printf("%-5s %-22s %10.2f  %s%n", p.getId(), p.getName(), p.getPrice(), p.getCategory());
        }
    }

    private static void showProduct(String id) {
        Product p = catalog.withDeadlineAfter(TIMEOUT_S, TimeUnit.SECONDS)
                .getProduct(GetProductRequest.newBuilder().setProductId(id).build());
        System.out.println(p.getId() + " | " + p.getName() + " | " + p.getPrice()
                + " | " + p.getCategory() + "\n  " + p.getDescription());
    }

    private static void showStock(String id) {
        int q = inventory.withDeadlineAfter(TIMEOUT_S, TimeUnit.SECONDS)
                .checkStock(StockRequest.newBuilder().setProductId(id).build()).getQuantity();
        System.out.println("Stock of " + id + ": " + q);
    }

    private static void placeOrder(String[] t) {
        List<OrderItem> items = new ArrayList<>();
        for (String spec : Arrays.copyOfRange(t, 2, t.length)) {
            String[] parts = spec.split(":");
            if (parts.length != 2) throw new IllegalArgumentException("bad item '" + spec + "', expected id:qty");
            try {
                items.add(OrderItem.newBuilder()
                        .setProductId(parts[0]).setQuantity(Integer.parseInt(parts[1])).build());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("quantity is not a number in '" + spec + "'");
            }
        }
        OrderResponse r = orders.withDeadlineAfter(TIMEOUT_S * 2, TimeUnit.SECONDS).placeOrder(
                PlaceOrderRequest.newBuilder().setCustomerId(t[1]).addAllItems(items).build());
        System.out.println(r.getOrderId() + " -> " + r.getStatus() + ": " + r.getMessage());
    }

    private static void listOrders(String customer) {
        Iterator<OrderResponse> it = orders.withDeadlineAfter(TIMEOUT_S, TimeUnit.SECONDS)
                .listOrders(ListOrdersRequest.newBuilder().setCustomerId(customer).build());
        boolean any = false;
        while (it.hasNext()) {
            OrderResponse o = it.next();
            any = true;
            StringBuilder sb = new StringBuilder();
            o.getItemsList().forEach(i -> sb.append(i.getProductId()).append('x').append(i.getQuantity()).append(' '));
            System.out.println(o.getOrderId() + " | " + o.getStatus() + " | " + sb + "| " + o.getMessage());
        }
        if (!any) System.out.println("No orders for " + customer);
    }

    private static void printError(StatusRuntimeException e) {
        Status s = e.getStatus();
        switch (s.getCode()) {
            case UNAVAILABLE -> System.out.println("Service unavailable: " + s.getDescription()
                    + " (is the service running?)");
            case DEADLINE_EXCEEDED -> System.out.println("The service took too long to answer (timeout).");
            default -> System.out.println("Error " + s.getCode() + ": " + s.getDescription());
        }
    }

    private static void need(String[] t, int n, String usage) {
        if (t.length < n) throw new IllegalArgumentException(usage);
    }
}