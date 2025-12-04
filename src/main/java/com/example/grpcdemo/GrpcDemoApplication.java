package com.example.grpcdemo;

import com.example.grpcdemo.client.ProductGrpcClient;
import com.example.grpcdemo.proto.ProductResponse;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class GrpcDemoApplication implements CommandLineRunner {

    @Autowired
    private ProductGrpcClient grpcClient;

    public static void main(String[] args) {
        SpringApplication.run(GrpcDemoApplication.class, args);
    }

    @Override
    public void run(String... args) throws Exception {
        System.out.println("Starting gRPC Spring Boot Demo...");

        // Attendre que le serveur soit prêt
        Thread.sleep(2000);

        // === TESTS AUTOMATIQUES ===
        testUnaryRpc();              // 1. UNARY RPC - Get Product
        testCreateProduct();         // 2. UNARY RPC - Create Product
        testServerStreaming();       // 3. SERVER STREAMING
        testClientStreaming();       // 4. CLIENT STREAMING
        testBidirectionalStreaming();// 5. BIDIRECTIONAL STREAMING
        
        System.out.println("\nAll gRPC tests completed!");
    }

    private void testUnaryRpc() throws InterruptedException {
        System.out.println("\n" + "=".repeat(50));
        System.out.println("1. TESTING UNARY RPC CALLS");
        System.out.println("=".repeat(50));

        // Get existing product
        ProductResponse response = grpcClient.getProduct("1");
        if (response.hasProduct() && !response.getProduct().getId().isEmpty()) {
            System.out.println("Found product: " + response.getProduct().getName());
        } else {
            System.out.println("Product not found");
        }

        Thread.sleep(1000);
    }

    private void testCreateProduct() throws InterruptedException {
        System.out.println("\n" + "=".repeat(50));
        System.out.println("2. TESTING PRODUCT CREATION");
        System.out.println("=".repeat(50));

        ProductResponse response = grpcClient.createProduct("Google Pixel 8", "Smartphone Android flagship", 799.99, 40, "Electronics");

        if (response.hasProduct() && !response.getProduct().getId().isEmpty()) {
            // Correction ici : la chaîne coupée a été recollée
            System.out.println("Created product: " + response.getProduct().getName() + " with ID: " + response.getProduct().getId());
        }
        Thread.sleep(1000);
    }

    private void testServerStreaming() throws InterruptedException {
        System.out.println("\n" + "=".repeat(50));
        System.out.println("3. TESTING SERVER STREAMING");
        System.out.println("=".repeat(50));
        grpcClient.streamProducts("Electronics");
    }

    private void testClientStreaming() throws InterruptedException {
        System.out.println("\n" + "=".repeat(50));
        System.out.println("4. TESTING CLIENT STREAMING");
        System.out.println("=".repeat(50));
        grpcClient.bulkCreateProducts();
    }

    private void testBidirectionalStreaming() throws InterruptedException {
        System.out.println("\n" + "=".repeat(50));
        System.out.println("5. TESTING BIDIRECTIONAL STREAMING");
        System.out.println("=".repeat(50));
        grpcClient.monitorStock();
    }
}