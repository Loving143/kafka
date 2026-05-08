package com.kafka.serviceImpl;

import org.springframework.stereotype.Service;

import com.kafka.KafkaProducerServicee;
import com.kafka.dto.UserEvent;
import com.kafka.entity.UserEntity;
import com.kafka.repository.UserRepository;

@Service
public class UserServiceImpl {

    private final UserRepository userRepository;
    private final KafkaProducerServicee kafkaProducerService;

    // Constructor Injection
    public UserServiceImpl(UserRepository userRepository,
                       KafkaProducerServicee kafkaProducerService) {

        this.userRepository = userRepository;
        this.kafkaProducerService = kafkaProducerService;
    }

    public UserEntity createUser(UserEntity user) {

    	UserEntity savedUser = userRepository.save(user);

        UserEvent event = new UserEvent();

        event.setUserId(savedUser.getId());
        event.setName(savedUser.getName());
        event.setEmail(savedUser.getEmail());

        kafkaProducerService.publishUserCreated(event);

        return savedUser;
    }
}