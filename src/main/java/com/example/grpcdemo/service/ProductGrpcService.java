package com.example.grpcdemo.service; 
import com.example.grpcdemo.proto.*; 
import io.grpc.stub.StreamObserver; 
import net.devh.boot.grpc.server.service.GrpcService; 
import org.springframework.beans.factory.annotation.Autowired; 
 
import java.util.List; 
import java.util.concurrent.atomic.AtomicInteger; 
 
@GrpcService 
public class ProductGrpcService extends 
ProductServiceGrpc.ProductServiceImplBase { 
 
    @Autowired 
    private ProductService productService; 
 
    // === UNARY RPC === 
    @Override 
    public void getProduct(ProductRequest request,  
                    StreamObserver<ProductResponse> responseObserver) { 
     System.out.println("GetProduct called for ID: " + request.getId());     
     try {Product product = productService.getProductById(request.getId()); 
            ProductResponse response; 
            if (product != null) { 
                response = ProductResponse.newBuilder() 
                    .setProduct(product) 
                    .build(); 
            } else { 
                // Retourner un produit vide si non trouvé 
                response = ProductResponse.newBuilder() 
                    .setProduct(Product.getDefaultInstance()) 
                    .build();  } 
             
            responseObserver.onNext(response); 
            responseObserver.onCompleted(); 
             
        } catch (Exception e) { responseObserver.onError(e); } 
    } 
 
    @Override 
    public void createProduct(CreateProductRequest request, 
                       StreamObserver<ProductResponse> responseObserver) { 
        System.out.println("CreateProduct: " + request.getName()); 
        try {   Product product = productService.createProduct( 
                request.getName(), 
                request.getDescription(), 
                request.getPrice(), 
                request.getStock(), 
                request.getCategory() 
            ); 
                ProductResponse response = ProductResponse.newBuilder() 
                .setProduct(product) 
                .build(); 
                 
                responseObserver.onNext(response); 
                responseObserver.onCompleted(); 
        } catch (Exception e) { responseObserver.onError(e); } 
    } 
 
    // === SERVER STREAMING === 
    @Override 
    public void streamProducts(ProductListRequest request, 
                        StreamObserver<ProductResponse> responseObserver) { 
    System.out.println("StreamProducts for category: " + 
request.getCategory()); 
         
        try { List<Product> products; 
            if (request.getCategory().isEmpty()) { 
                products = productService.getAllProducts(); 
            } else { 
  products = productService.getProductsByCategory(request.getCategory()); } 
             
            // Envoi de chaque produit individuellement 
            for (Product product : products) { 
                ProductResponse response = ProductResponse.newBuilder() 
                    .setProduct(product) 
                    .build(); 
                     
            System.out.println("Streaming product: " + product.getName()); 
            responseObserver.onNext(response); 
                 
                // Simulation d'un délai pour voir le streaming 
                Thread.sleep(1000); } 
             
            responseObserver.onCompleted(); 
            System.out.println("StreamProducts completed"); 
             
        } catch (Exception e) { responseObserver.onError(e); } 
    } 
 
    // === CLIENT STREAMING === 
    @Override 
    public StreamObserver<CreateProductRequest> bulkCreateProducts( 
            StreamObserver<ProductListResponse> responseObserver) { 
         
        System.out.println("BulkCreateProducts started"); 
        return new StreamObserver<CreateProductRequest>() { 
 private final List<Product> createdProducts = new java.util.ArrayList<>(); 
             
        @Override 
        public void onNext(CreateProductRequest request) { 
            System.out.println("Receiving product: " + request.getName()); 
                 
                // Création du produit 
                Product product = productService.createProduct( 
                    request.getName(), 
                    request.getDescription(), 
                    request.getPrice(), 
                    request.getStock(), 
                    request.getCategory() ); 
                 
                createdProducts.add(product); 
            } 
             
   @Override 
   public void onError(Throwable t) { 
    System.err.println("Error in bulkCreateProducts: " + t.getMessage()); } 
             
    @Override 
    public void onCompleted() { 
     System.out.println("BulkCreateProducts completed, created: " + 
createdProducts.size()); 
                 
                // Construction de la réponse 
ProductListResponse response = ProductListResponse.newBuilder() 
                    .addAllProducts(createdProducts) 
                    .setTotalPages(1) 
                    .setCurrentPage(1) 
                    .build(); 
                     
                responseObserver.onNext(response); 
                responseObserver.onCompleted(); } 
        }; 
    } 
 
    // === BIDIRECTIONAL STREAMING === 
    @Override 
    public StreamObserver<ProductRequest> monitorStock( 
            StreamObserver<ProductResponse> responseObserver) { 
         
        System.out.println("MonitorStock started"); 
      return new StreamObserver<ProductRequest>() { 
         private final AtomicInteger requestCount = new AtomicInteger(0); 
             
    @Override 
    public void onNext(ProductRequest request) { 
       int count = requestCount.incrementAndGet(); 
 System.out.println("Stock check request " + count + " for product: " + 
request.getId());  
      
try { Product product = productService.getProductById(request.getId()); 
                     
       if (product != null) { 
        // Simulation de mise à jour aléatoire du stock 
 int currentStock = product.getStock(); 
 int newStock = Math.max(0, currentStock + (int)(Math.random() * 10 - 5)); 
                         
 Product updatedProduct = Product.newBuilder(product) 
                            .setStock(newStock) 
                            .build(); 
                         
  ProductResponse response = ProductResponse.newBuilder() 
                            .setProduct(updatedProduct) 
                            .build(); 
                             
  System.out.println("Sending stock update: " + updatedProduct.getName() +  
                                         " - Stock: " + newStock); 
                        responseObserver.onNext(response); 
                         
                        // Mise à jour dans le service 
                        productService.updateProduct( 
                            updatedProduct.getId(), 
                            updatedProduct.getName(), 
                            updatedProduct.getDescription(), 
                            updatedProduct.getPrice(), 
                            updatedProduct.getStock(), 
                            updatedProduct.getCategory() ); 
                    }        
                    // Petit délai pour simuler le traitement 
                    Thread.sleep(500);   
                } catch (Exception e) { 
    System.err.println("Error processing stock check: " + e.getMessage()); 
                } 
            }  
    @Override 
    public void onError(Throwable t) { 
System.err.println("Error in monitorStock: " + t.getMessage()); } 
    @Override 
    public void onCompleted() { 
System.out.println("MonitorStock completed. Total requests: " + 
requestCount.get()); 
responseObserver.onCompleted();} 
}; 
} 
@Override 
public void updateProduct(UpdateProductRequest request, 
StreamObserver<ProductResponse> responseObserver) { 
System.out.println("UpdateProduct: " + request.getId());   
try {   Product product = productService.updateProduct( 
request.getId(), 
request.getName(), 
request.getDescription(), 
request.getPrice(), 
request.getStock(), 
request.getCategory()); 
ProductResponse response; 
if (product != null) { 
response = ProductResponse.newBuilder() 
.setProduct(product) 
.build(); 
} else { response = ProductResponse.newBuilder() 
.setProduct(Product.getDefaultInstance()) 
.build(); } 
responseObserver.onNext(response); 
responseObserver.onCompleted(); 
} catch (Exception e) { responseObserver.onError(e); } 
} 
@Override 
public void deleteProduct(ProductRequest request, 
StreamObserver<DeleteProductResponse> responseObserver) { 
System.out.println("DeleteProduct: " + request.getId()); 
try {boolean success = productService.deleteProduct(request.getId()); 
DeleteProductResponse response = DeleteProductResponse.newBuilder() 
.setSuccess(success) 
.setMessage(success ? "Product deleted successfully" : 
"Product not found") 
.build(); 
responseObserver.onNext(response); 
responseObserver.onCompleted(); 
} catch (Exception e) { responseObserver.onError(e); } 
} 
}