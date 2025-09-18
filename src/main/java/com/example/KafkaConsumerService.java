package com.example;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.util.Properties;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collections;

public class KafkaConsumerService implements Runnable {
    private final KafkaConsumer<String, String> consumer;
    //private static final String TOPIC_NAME = "names-topic";
    private static final String GROUP_ID = "names-group";
    private final DatabaseManager dbManager;
    private volatile boolean running = true;
    private final String topicName;

    public KafkaConsumerService(DatabaseManager dbManager, String topicName) {
        this.dbManager = dbManager;
        this.topicName = topicName;
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv("KAFKA_BOOTSTRAP_SERVERS"));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 1000);


        consumer = new KafkaConsumer<>(props);
    }

    @Override
    public void run() {
        try {
            this.consumer.subscribe(Collections.singletonList(topicName));
            while (running) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    String name = record.value();
                    String tableName = topicName.equals("names-topic") ? "messages" : "messages2";
                    dbManager.insertMessage(name, tableName);
                }
            }
        } catch (Exception e) {
            if (e instanceof SQLException) {
                System.out.println("Error al insertar mensaje en la base de datos: " + e.getMessage());
            }
            e.printStackTrace();
        } finally {
            this.stop();
        }
    }

    public void stop() {
        running = false;
        consumer.close();
    }
}
