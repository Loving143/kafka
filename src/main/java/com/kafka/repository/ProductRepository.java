package com.kafka.repository;

import org.springframework.data.jpa.repository.JpaRepository;

import com.kafka.entity.Product;

public interface ProductRepository extends JpaRepository<Product, Long> {

}
