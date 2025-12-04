package com.example.grpcdemo.client;

import com.example.grpcdemo.proto.*;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Service;
import io.grpc.stub.StreamObserver;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

@Service
public class ProductGrpcClient {

    @GrpcClient("product-service")
    private ProductServiceGrpc.ProductServiceBlockingStub blockingStub;

    @GrpcClient("product-service")
    private ProductServiceGrpc.ProductServiceStub asyncStub;

    // === UNARY CALLS ===
    public ProductResponse getProduct(String id) {
        System.out.println("\n=== UNARY RPC: GetProduct ===");
        ProductRequest request = ProductRequest.newBuilder().setId(id).build();
        return blockingStub.getProduct(request);
    }

    public ProductResponse createProduct(String name, String description, double price, int stock, String category) {
        System.out.println("\n=== UNARY RPC: CreateProduct ===");
        CreateProductRequest request = CreateProductRequest.newBuilder()
                .setName(name)
                .setDescription(description)
                .setPrice(price)
                .setStock(stock)
                .setCategory(category)
                .build();
        return blockingStub.createProduct(request);
    }

    // === SERVER STREAMING ===
    public void streamProducts(String category) throws InterruptedException {
        System.out.println("\n=== SERVER STREAMING: StreamProducts ===");
        ProductListRequest request = ProductListRequest.newBuilder()
                .setCategory(category)
                .setPage(1)
                .setSize(10)
                .build();

        final CountDownLatch finishLatch = new CountDownLatch(1);

        asyncStub.streamProducts(request, new StreamObserver<ProductResponse>() {
            @Override
            public void onNext(ProductResponse response) {
                Product product = response.getProduct();
                // Correction ici : tout sur une seule ligne
                System.out.println("Received product: " + product.getName() + " | Price: $" + product.getPrice() + " | Stock: " + product.getStock());
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Stream failed: " + t.getMessage());
                finishLatch.countDown();
            }

            @Override
            public void onCompleted() {
                System.out.println("Stream completed");
                finishLatch.countDown();
            }
        });

        finishLatch.await(1, TimeUnit.MINUTES);
    }

    // === CLIENT STREAMING ===
    public void bulkCreateProducts() throws InterruptedException {
        System.out.println("\n=== CLIENT STREAMING: BulkCreateProducts ===");
        final CountDownLatch finishLatch = new CountDownLatch(1);

        // Correction ici : déclaration propre sans saut de ligne bizarre
        StreamObserver<CreateProductRequest> requestObserver = asyncStub.bulkCreateProducts(new StreamObserver<ProductListResponse>() {
            @Override
            public void onNext(ProductListResponse response) {
                System.out.println("Bulk creation completed!");
                System.out.println("Total products created: " + response.getProductsCount());
                for (Product product : response.getProductsList()) {
                    // Correction ici : concatenation propre
                    System.out.println("-" + product.getName() + "(ID: " + product.getId() + ")");
                }
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Bulk creation failed: " + t.getMessage());
                finishLatch.countDown();
            }

            @Override
            public void onCompleted() {
                System.out.println("Bulk create process finished");
                finishLatch.countDown();
            }
        });

        // Envoi de plusieurs produits
        String[] products = {
            "Tablet Samsung,Electronics,299.99,50",
            "Wireless Headphones,Electronics,149.99,75",
            "Desk Lamp,Home,39.99,30",
            "Notebook,Stationery,9.99,200"
        };

        for (String productData : products) {
            String[] parts = productData.split(",");
            CreateProductRequest request = CreateProductRequest.newBuilder()
                    .setName(parts[0])
                    .setCategory(parts[1])
                    .setPrice(Double.parseDouble(parts[2]))
                    .setStock(Integer.parseInt(parts[3]))
                    .setDescription("High quality " + parts[0].toLowerCase())
                    .build();

            System.out.println("Sending: " + parts[0]);
            requestObserver.onNext(request);
            Thread.sleep(1000); // Délai entre les envois
        }

        requestObserver.onCompleted();
        finishLatch.await(1, TimeUnit.MINUTES);
    }

    // === BIDIRECTIONAL STREAMING ===
    public void monitorStock() throws InterruptedException {
        System.out.println("\n= BIDIRECTIONAL STREAMING: MonitorStock =");

        final CountDownLatch finishLatch = new CountDownLatch(1);
        final List<String> productIds = List.of("1", "2", "3", "1", "2");

        StreamObserver<ProductRequest> requestObserver = asyncStub.monitorStock(new StreamObserver<ProductResponse>() {
            @Override
            public void onNext(ProductResponse response) {
                Product product = response.getProduct();
                System.out.println("Stock update - " + product.getName() + ": " + product.getStock() + " units");
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Stock monitoring failed: " + t.getMessage());
                finishLatch.countDown();
            }

            @Override
            public void onCompleted() {
                System.out.println("Stock monitoring completed");
                finishLatch.countDown();
            }
        });

        // Envoi des requêtes de monitoring
        for (String productId : productIds) {
            ProductRequest request = ProductRequest.newBuilder()
                    .setId(productId)
                    .build();

            System.out.println("Requesting stock for product ID: " + productId);
            requestObserver.onNext(request);
            Thread.sleep(2000); // Délai entre les requêtes
        }

        requestObserver.onCompleted();
        finishLatch.await(2, TimeUnit.MINUTES);
    }
}