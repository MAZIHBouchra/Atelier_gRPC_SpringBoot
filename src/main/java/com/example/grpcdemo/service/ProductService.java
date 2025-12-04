package com.example.grpcdemo.service; 
import com.example.grpcdemo.proto.*; 
import org.springframework.stereotype.Service; 
 
import java.util.*; 
import java.util.concurrent.ConcurrentHashMap; 
import java.util.stream.Collectors; 
 
@Service 
public class ProductService { 
     
   private final Map<String, Product> products = new ConcurrentHashMap<>(); 
    private int idCounter = 1; 
    // Données de test 
    public ProductService() { initializeSampleData(); } 
     
    private void initializeSampleData() { 
        createProduct(Product.newBuilder() 
            .setId("1") 
            .setName("Laptop Dell XPS") 
            .setDescription("Ordinateur portable haut de gamme") 
            .setPrice(1299.99) 
            .setStock(15) 
            .setCategory("Electronics") 
            .setCreatedAt("2024-01-15") 
            .build()); 
             
        createProduct(Product.newBuilder() 
            .setId("2") 
            .setName("iPhone 15") 
            .setDescription("Smartphone Apple dernière génération") 
            .setPrice(999.99) 
            .setStock(25) 
            .setCategory("Electronics") 
            .setCreatedAt("2024-01-16") 
            .build()); 
             
        createProduct(Product.newBuilder() 
            .setId("3") 
            .setName("Book: Clean Code") 
            .setDescription("Livre de programmation") 
            .setPrice(39.99) 
            .setStock(100) 
            .setCategory("Books") 
            .setCreatedAt("2024-01-17") 
            .build()); 
    } 
     
    private void createProduct(Product product) { 
        products.put(product.getId(), product); } 
     
    public Product getProductById(String id) { return products.get(id); } 
     
    public List<Product> getAllProducts() { 
        return new ArrayList<>(products.values());  } 
     
    public List<Product> getProductsByCategory(String category) { 
        return products.values().stream() 
            .filter(p -> p.getCategory().equalsIgnoreCase(category)) 
            .collect(Collectors.toList());  } 
     
 public Product createProduct(String name, String description, double 
price, int stock, String category) { 
        String id = String.valueOf(++idCounter); 
        Product product = Product.newBuilder() 
            .setId(id) 
            .setName(name) 
            .setDescription(description) 
            .setPrice(price) 
            .setStock(stock) 
            .setCategory(category) 
            .setCreatedAt(java.time.LocalDate.now().toString()) 
            .build(); 
        products.put(id, product); 
        return product; } 
     
    public Product updateProduct(String id, String name, String 
description, double price, int stock, String category) { 
        Product existing = products.get(id); 
        if (existing == null) {  return null; } 
        Product updated = Product.newBuilder(existing) 
            .setName(name) 
            .setDescription(description) 
            .setPrice(price) 
            .setStock(stock) 
            .setCategory(category) 
            .build(); 
             
        products.put(id, updated); 
        return updated; 
    } 
     
    public boolean deleteProduct(String id) { 
      return products.remove(id) != null;  } 
    public int getTotalProducts() { return products.size();  } 
} 