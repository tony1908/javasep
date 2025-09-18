package com.example;

import java.sql.SQLException;
import io.javalin.Javalin;
import java.util.Map;
import com.fasterxml.jackson.databind.ObjectMapper;

public class App {
    public static void main(String[] args) {
        DatabaseManager dbManager = null;
        KafkaConsumerService consumerService = null;
        KafkaConsumerService consumerService2 = null;
        KafkaProducerService producerService = null;
        int port = Integer.parseInt(System.getenv("PORT"));

        try {
            dbManager = new DatabaseManager();
            consumerService = new KafkaConsumerService(dbManager, "names-topic");
            consumerService2 = new KafkaConsumerService(dbManager, "names-topic2");
            producerService = new KafkaProducerService();

            Thread consumerThread = new Thread(consumerService);
            consumerThread.start();

            Thread consumerThread2 = new Thread(consumerService2);
            consumerThread2.start();

            ObjectMapper objectMapper = new ObjectMapper();

            final DatabaseManager finalDbManager = dbManager;
            final KafkaConsumerService finalConsumerService = consumerService;
            final KafkaConsumerService finalConsumerService2 = consumerService2;
            final KafkaProducerService finalProducerService = producerService;

            Javalin app = Javalin.create().start(port);
            app.get("/", ctx -> {
                ctx.result("Hallo Leute");
            });

            app.post("/message", ctx -> {
                String requestBody = ctx.body();
                @SuppressWarnings("unchecked")
                Map<String, String> requestMap = objectMapper.readValue(requestBody, Map.class);
                String name = requestMap.get("name");
                String name2 = requestMap.get("name2");
                finalProducerService.sendName(name, "names-topic");
                finalProducerService.sendName(name2, "names-topic2");
                ctx.status(200).result("Message sent successfully");
            });

            app.get("/last-message", ctx -> {
                try {
                    String lastMessage = finalDbManager.getLastMessage("messages");
                    ctx.json(Map.of("message", lastMessage));
                } catch (SQLException e) {
                    e.printStackTrace();
                    ctx.status(500).result("Error al obtener el último mensaje");
                }
            });

            app.get("/last-message2", ctx -> {
                try {
                    String lastMessage = finalDbManager.getLastMessage("messages2");
                    ctx.json(Map.of("message", lastMessage));
                } catch (SQLException e) {
                    e.printStackTrace();
                    ctx.status(500).result("Error al obtener el último mensaje");
                }
            });

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    finalDbManager.close();
                    finalConsumerService.stop();
                    finalProducerService.close();
                    finalConsumerService2.stop();
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }));

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}