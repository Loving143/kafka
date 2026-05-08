package com.kafka.serviceImpl;

import org.springframework.stereotype.Service;

import com.kafka.KafkaProducerServicee;
import com.kafka.dto.ProductEvent;
import com.kafka.entity.Product;
import com.kafka.entity.UserEntity;
import com.kafka.repository.ProductRepository;
import com.kafka.repository.UserRepository;

@Service
public class ProductServiceImpl {

    private final ProductRepository productRepository;
    private final UserRepository userRepository;
    private final KafkaProducerServicee kafkaProducerService;

    // Constructor Injection
    public ProductServiceImpl(ProductRepository productRepository,
                          UserRepository userRepository,
                          KafkaProducerServicee kafkaProducerService) {

        this.productRepository = productRepository;
        this.userRepository = userRepository;
        this.kafkaProducerService = kafkaProducerService;
    }

    public Product createProduct(Long userId, Product product) {

        UserEntity user = userRepository.findById(userId)
                .orElseThrow(() -> new RuntimeException("User not found"));

        product.setUser(user);

        Product savedProduct = productRepository.save(product);

        ProductEvent event = new ProductEvent();

        event.setProductId(savedProduct.getId());
        event.setProductName(savedProduct.getProductName());
        event.setPrice(savedProduct.getPrice());
        event.setUserId(userId);

        kafkaProducerService.publishProductCreated(event);

        return savedProduct;
    }

    public void deleteProduct(Long productId) {

        Product product = productRepository.findById(productId)
                .orElseThrow(() -> new RuntimeException("Product not found"));

        ProductEvent event = new ProductEvent();

        event.setProductId(product.getId());
        event.setProductName(product.getProductName());
        event.setPrice(product.getPrice());
        event.setUserId(product.getUser().getId());

        kafkaProducerService.publishProductDeleted(event);

        productRepository.delete(product);
    }
}