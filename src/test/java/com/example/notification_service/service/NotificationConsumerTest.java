package com.example.notification_service.service;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

public class NotificationConsumerTest {
    private NotificationConsumer consumer;
    private Logger logger;
    private ListAppender<ILoggingEvent> appender;

    @BeforeEach
    void setUp() {
        consumer = new NotificationConsumer(new JsonMapper());

        logger = (Logger) LoggerFactory.getLogger(NotificationConsumer.class);

        appender = new ListAppender<>();
        appender.start();

        logger.addAppender(appender);
    }

    @AfterEach
    void cleanup() {
        logger.detachAppender(appender);
        appender.stop();
    }

    @Test
    void shouldProcessValidOrderCreatedEvent() {
        UUID orderId = UUID.randomUUID();

        String message = """
                {
                    "orderId": "%s",
                    "customerId": 15,
                    "product": "Laptop",
                    "quantity": 2,
                    "createdAt": "2026-11-25T10:30:00Z"
                }
                """.formatted(orderId);

        consumer.consume(message);

        var logs = appender.list.stream()
                .map(ILoggingEvent::getFormattedMessage)
                .toList();

        assertTrue(logs.stream().anyMatch(log ->
                log.startsWith("Received Kafka message:")));

        assertTrue(logs.stream().anyMatch(log ->
                log.startsWith("Received order-created event:")));

        assertTrue(logs.stream().anyMatch(log ->
                log.contains("Email sent to customer: 15")
                        && log.contains("Order ID: " + orderId)
                        && log.contains("Product: Laptop")
                        && log.contains("Quantity: 2")));
    }

    @Test
    void shouldLogReceivedKafkaMessage() {
        UUID orderId = UUID.randomUUID();

        String message = """
                {
                    "orderId": "%s",
                    "customerId": 15,
                    "product": "Laptop",
                    "quantity": 2,
                    "createdAt": "2026-11-25T10:30:00Z"
                }
                """.formatted(orderId);

        consumer.consume(message);

        assertTrue(appender.list.stream().anyMatch(event ->
                event.getFormattedMessage().startsWith("Received Kafka message: ")
                        && event.getFormattedMessage().contains(message.trim())));
    }

    @Test
    void shouldLogErrorForInvalidJson() {
        String message = "{ invalid json }";

        assertDoesNotThrow(() -> consumer.consume(message));

        assertTrue(appender.list.stream().anyMatch(event ->
                event.getLevel() == ch.qos.logback.classic.Level.ERROR
                        && event.getFormattedMessage().startsWith("Malformed order JSON")));
    }

    @Test
    void shouldLogEmailDetails() {
        UUID orderId = UUID.randomUUID();

        String message = """
                {
                    "orderId": "%s",
                    "customerId": 42,
                    "product": "Phone",
                    "quantity": 3,
                    "createdAt": "2026-11-25T10:30:00Z"
                }
                """.formatted(orderId);

        consumer.consume(message);

        assertTrue(appender.list.stream().anyMatch(event ->
                event.getLevel() == Level.INFO
                        && event.getFormattedMessage().contains(
                        "Email sent to customer: 42; Order ID: " + orderId
                                + "; Product: Phone; Quantity: 3")));
    }
}
