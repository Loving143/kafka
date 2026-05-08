package com.kafka.repository;

import org.springframework.data.jpa.repository.JpaRepository;

import com.kafka.entity.UserEntity;

public interface UserRepository extends JpaRepository<UserEntity, Long> {
}