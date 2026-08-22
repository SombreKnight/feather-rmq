package io.github.sombreknight.feather.rmq.samples;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * feather-rmq 示例应用（连接本地 RabbitMQ，端口 9090）。
 *
 * @author sombreknight
 * @since 0.1.0
 */
@SpringBootApplication
public class SamplesApplication {

    public static void main(String[] args) {
        SpringApplication.run(SamplesApplication.class, args);
    }
}
