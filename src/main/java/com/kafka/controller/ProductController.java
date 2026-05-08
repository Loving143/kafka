package com.kafka.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.kafka.entity.Product;
import com.kafka.serviceImpl.ProductServiceImpl;

@RestController

@RequestMapping("/api/products")
public class ProductController {

	@Autowired
    private  ProductServiceImpl productService;

    @PostMapping("/{userId}")
    public Product createProduct(@PathVariable Long userId,
                                 @RequestBody Product product) {

        return productService.createProduct(userId, product);
    }

    @DeleteMapping("/{productId}")
    public String deleteProduct(@PathVariable Long productId) {

        productService.deleteProduct(productId);

        return "Product Deleted Successfully";
    }
}