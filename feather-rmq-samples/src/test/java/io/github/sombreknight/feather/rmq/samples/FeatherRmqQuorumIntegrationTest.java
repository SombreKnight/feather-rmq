package io.github.sombreknight.feather.rmq.samples;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sombreknight.feather.rmq.annotation.FeatherListener;
import io.github.sombreknight.feather.rmq.core.FeatherProducer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.stereotype.Component;

import jakarta.annotation.Resource;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ConcurrentLinkedQueue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * 端到端 quorum 集成测试：{@code feather.rmq.queue-type=quorum} 下框架声明的
 * 业务队列 / DLQ / 延迟队列必须带 {@code x-queue-type=quorum} 且被 broker 接受
 * （正面复验 issue #6 的 406 冲突场景），消息往返与延迟链路在 quorum 队列上正常。
 *
 * <p>需要本地 RabbitMQ ≥ 3.13（quorum 的 per-message TTL 依赖），不可达时整类跳过。
 * 管理 API 断言仅在本地 15672 可达时执行（CI 的 services 未暴露该端口）。</p>
 */
@SpringBootTest(classes = FeatherRmqQuorumIntegrationTest.QuorumTestApp.class,
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "spring.application.name=quorum-test-app",
                "feather.rmq.queue-type=quorum",
                "feather.rmq.publisher-retry-max=1",
                "feather.rmq.publisher-retry-base-delay=100ms",
                "feather.rmq.publisher-confirm-timeout=2s"
        })
@Import(FeatherRmqQuorumIntegrationTest.QuorumConsumers.class)
class FeatherRmqQuorumIntegrationTest {

    private static boolean rabbitReachable;
    private static boolean managementReachable;

    @Resource
    private FeatherProducer producer;

    @Resource
    private ObjectMapper objectMapper;

    @BeforeAll
    static void checkBroker() {
        rabbitReachable = canConnect("localhost", 5672);
        assumeTrue(rabbitReachable, "RabbitMQ not reachable, skipping quorum integration tests");
        managementReachable = canConnect("localhost", 15672);
    }

    @BeforeEach
    void clearQueues() {
        QuorumConsumers.DIRECT.clear();
        QuorumConsumers.DELAYED.clear();
    }

    @Test
    void directRoundTripOnQuorumQueue() throws Exception {
        producer.direct("qit.direct", "hello-quorum");
        assertThat(await(QuorumConsumers.DIRECT)).isEqualTo("hello-quorum");
    }

    @Test
    void delayedDeliveryOnQuorumQueue() throws Exception {
        // 延迟链路 = per-message TTL + DLX 死信回投：验证 quorum 队列下该链路可用（需 3.13+）
        long start = System.currentTimeMillis();
        producer.delay("qit.delay", "hello-quorum-delay", Duration.ofSeconds(2));
        assertThat(await(QuorumConsumers.DELAYED)).isEqualTo("hello-quorum-delay");
        assertThat(System.currentTimeMillis() - start).isGreaterThanOrEqualTo(1500);
    }

    @Test
    void declaredQueuesAreQuorumOnBroker() throws Exception {
        assumeTrue(managementReachable, "management API not reachable, skipping type assertion");
        // 队列名 = {producer}.{consumer}.{bindKey}（框架命名约定，dlq 由 @FeatherListener 自动声明）
        assertThat(queueType("quorum-test-app.quorum-test-app.qit.direct"))
                .as("business queue must be declared as quorum")
                .isEqualTo("quorum");
        assertThat(queueType("quorum-test-app.quorum-test-app.qit.direct.dlq"))
                .as("dlq must be declared as quorum")
                .isEqualTo("quorum");
        // 延迟队列在首次 delay 发送时声明
        producer.delay("qit.delay", "warm-up", Duration.ofSeconds(30));
        assertThat(queueType("quorum-test-app.direct.delay.qit.delay.30s"))
                .as("delay queue must be declared as quorum")
                .isEqualTo("quorum");
    }

    // ==================== 测试消费者 ====================

    /**
     * 独立测试应用：不加载 SamplesApplication 主类（避免其存量队列名与 quorum 配置冲突），
     * 仅装配 feather-rmq 自动配置 + 测试消费者。
     */
    @SpringBootConfiguration
    @EnableAutoConfiguration
    public static class QuorumTestApp {
    }

    @Component
    public static class QuorumConsumers {

        static final ConcurrentLinkedQueue<String> DIRECT = new ConcurrentLinkedQueue<>();
        static final ConcurrentLinkedQueue<String> DELAYED = new ConcurrentLinkedQueue<>();

        @FeatherListener(bindKey = "qit.direct")
        public void onDirect(String payload) {
            DIRECT.add(payload);
        }

        @FeatherListener(bindKey = "qit.delay")
        public void onDelay(String payload) {
            DELAYED.add(payload);
        }
    }

    // ==================== 辅助 ====================

    private String queueType(String queueName) throws Exception {
        // GET /api/queues/%2F/{queueName} → { "arguments": { "x-queue-type": "..." } }
        String encoded = URLEncoder.encode(queueName, StandardCharsets.UTF_8);
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:15672/api/queues/%2F/" + encoded))
                .header("Authorization", "Basic Z3Vlc3Q6Z3Vlc3Q=") // guest:guest
                .GET()
                .build();
        HttpResponse<String> response = HttpClient.newHttpClient().send(request,
                HttpResponse.BodyHandlers.ofString());
        JsonNode node = objectMapper.readTree(response.body());
        return node.path("arguments").path("x-queue-type").asText();
    }

    private static boolean canConnect(String host, int port) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), 1000);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private static String await(ConcurrentLinkedQueue<String> queue) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            String value = queue.poll();
            if (value != null) {
                return value;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("timed out waiting for message on queue");
    }
}
