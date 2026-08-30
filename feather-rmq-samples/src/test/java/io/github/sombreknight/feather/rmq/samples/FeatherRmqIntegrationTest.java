package io.github.sombreknight.feather.rmq.samples;

import io.github.sombreknight.feather.rmq.annotation.FeatherDlqHandler;
import io.github.sombreknight.feather.rmq.annotation.FeatherListener;
import io.github.sombreknight.feather.rmq.annotation.FeatherPublisher;
import io.github.sombreknight.feather.rmq.core.ExchangeType;
import io.github.sombreknight.feather.rmq.core.FeatherMessage;
import io.github.sombreknight.feather.rmq.core.FeatherProducer;
import io.github.sombreknight.feather.rmq.core.SendFailureHandler;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.stereotype.Component;

import jakarta.annotation.Resource;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * 端到端集成测试：需要本地 RabbitMQ（docker run -d -p 5672:5672 rabbitmq:3-management），
 * 不可达时整类跳过（CI 通过 services.rabbitmq 提供）。
 *
 * <p>覆盖：direct 往返、topic 通配、自定义头传递、延迟投递、失败重试→DLQ、
 * 不可路由 → 可靠性重发 → SendFailureHandler（publisher-confirms 链路）。</p>
 */
@SpringBootTest(classes = SamplesApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "feather.rmq.publisher-retry-max=1",
                "feather.rmq.publisher-retry-base-delay=100ms",
                "feather.rmq.publisher-confirm-timeout=2s"
        })
@Import({FeatherRmqIntegrationTest.TestConsumers.class, FeatherRmqIntegrationTest.TestConfig.class})
class FeatherRmqIntegrationTest {
    private static boolean rabbitReachable;

    @BeforeAll
    static void checkRabbit() {
        rabbitReachable = canConnect("localhost", 5672);
        assumeTrue(rabbitReachable, "RabbitMQ not reachable, skipping integration tests");
    }

    private static boolean canConnect(String host, int port) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), 1000);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    @Resource
    private FeatherProducer producer;

    @Resource
    private ItPublisher itPublisher;

    @BeforeEach
    void clearQueues() {
        TestConsumers.DIRECT.clear();
        TestConsumers.TOPIC.clear();
        TestConsumers.DELAYED.clear();
        TestConsumers.DLQ.clear();
        TestConsumers.HEADER.clear();
        TestConsumers.RETRY_SUCCESS.clear();
        TestConsumers.OVERRIDE.clear();
        TestConsumers.DECLARATIVE.clear();
        TestConsumers.RETRY_COUNTER.set(0);
        TestConfig.FAILURES.set(0);
    }

    @Test
    void directRoundTrip() throws Exception {
        producer.direct("it.direct", "hello-direct");
        assertThat(await(TestConsumers.DIRECT)).isEqualTo("hello-direct");
    }

    @Test
    void topicWildcardSubscription() throws Exception {
        producer.topic("it.topic.event", "hello-topic");
        assertThat(await(TestConsumers.TOPIC)).isEqualTo("hello-topic");
    }

    @Test
    void customHeadersReachConsumer() throws Exception {
        producer.direct("it.header", "with-headers", Map.of("x-it-source", "test"));
        assertThat(await(TestConsumers.HEADER)).isEqualTo("test");
    }

    @Test
    void delayedDeliveryArrivesEventually() throws Exception {
        long start = System.currentTimeMillis();
        producer.delay("it.delay", "hello-delay", Duration.ofSeconds(2));
        assertThat(await(TestConsumers.DELAYED)).isEqualTo("hello-delay");
        assertThat(System.currentTimeMillis() - start).isGreaterThanOrEqualTo(1500);
    }

    @Test
    void failureGoesToDlqAndDlqHandlerReceivesReason() throws Exception {
        producer.direct("it.fail", "will-fail");
        String dead = await(TestConsumers.DLQ);
        assertThat(dead).startsWith("will-fail").contains("always fails");
    }

    @Test
    void unroutableMessageEndsInSendFailureHandler() throws Exception {
        // 无任何消费者绑定 it.missing → mandatory return → 重发（retry-max=1）→ 耗尽 → SendFailureHandler
        producer.direct("it.missing", "unroutable");
        long deadline = System.currentTimeMillis() + 15_000;
        while (TestConfig.FAILURES.get() == 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(100);
        }
        assertThat(TestConfig.FAILURES.get()).isGreaterThan(0);
    }

    @Test
    void topicDelayedMessageReachesTopicConsumer() throws Exception {
        // delay 与 type 正交：topic 延迟消息到期死信回投 {app}.topic，按 TOPIC bindKey 订阅即可收到
        producer.send(ExchangeType.TOPIC, "it.topic.delay", "hello-topic-delay", Duration.ofSeconds(2), null);
        assertThat(await(TestConsumers.TOPIC)).isEqualTo("hello-topic-delay");
    }

    @Test
    void retrySucceedsOnSecondAttempt() throws Exception {
        // 第一次消费抛异常 → 指数退避重投 → 第二次成功（retryCount=1 暴露给消费者）
        producer.direct("it.retry.success", "retry-me");
        assertThat(await(TestConsumers.RETRY_SUCCESS)).isEqualTo("retry-me|retry=1");
    }

    @Test
    void declarativePublisherInterfaceEndToEnd() throws Exception {
        // 声明式发布者（接口代理）端到端：接口由测试类定义在 samples 主包下，被 Registrar 扫描注册
        itPublisher.send("via-interface");
        assertThat(await(TestConsumers.DECLARATIVE)).isEqualTo("via-interface");
    }

    @Test
    void queueNameOverrideTakesEffect() throws Exception {
        // queueName 覆盖默认命名：消息进入自定义队列而非约定队列
        producer.direct("it.override", "custom-queue-msg");
        assertThat(await(TestConsumers.OVERRIDE)).isEqualTo("custom-queue-msg");
    }

    // ==================== 测试消费者 ====================

    @Component
    public static class TestConsumers {

        static final ConcurrentLinkedQueue<String> DIRECT = new ConcurrentLinkedQueue<>();
        static final ConcurrentLinkedQueue<String> TOPIC = new ConcurrentLinkedQueue<>();
        static final ConcurrentLinkedQueue<String> DELAYED = new ConcurrentLinkedQueue<>();
        static final ConcurrentLinkedQueue<String> DLQ = new ConcurrentLinkedQueue<>();
        static final ConcurrentLinkedQueue<String> HEADER = new ConcurrentLinkedQueue<>();
        static final ConcurrentLinkedQueue<String> RETRY_SUCCESS = new ConcurrentLinkedQueue<>();
        static final ConcurrentLinkedQueue<String> OVERRIDE = new ConcurrentLinkedQueue<>();
        static final ConcurrentLinkedQueue<String> DECLARATIVE = new ConcurrentLinkedQueue<>();
        static final AtomicInteger RETRY_COUNTER = new AtomicInteger();

        @FeatherListener(bindKey = "it.direct")
        public void onDirect(String payload) {
            DIRECT.add(payload);
        }

        @FeatherListener(type = ExchangeType.TOPIC, bindKey = "it.topic.#")
        public void onTopic(String payload) {
            TOPIC.add(payload);
        }

        @FeatherListener(bindKey = "it.header")
        public void onHeader(String payload, FeatherMessage message) {
            HEADER.add(String.valueOf(message.getHeader("x-it-source")));
        }

        @FeatherListener(bindKey = "it.delay")
        public void onDelay(String payload) {
            DELAYED.add(payload);
        }

        @FeatherListener(bindKey = "it.fail", maxRetry = 0)
        public void onFail(String payload) {
            throw new IllegalStateException("it.fail always fails");
        }

        @FeatherDlqHandler(bindKey = "it.fail")
        public void onDead(String payload, FeatherMessage message) {
            DLQ.add(payload + "|" + message.getDeadReason());
        }

        @FeatherListener(bindKey = "it.retry.success")
        public void onRetrySuccess(String payload, FeatherMessage message) {
            if (RETRY_COUNTER.incrementAndGet() == 1) {
                throw new IllegalStateException("first attempt fails, will succeed on retry");
            }
            RETRY_SUCCESS.add(payload + "|retry=" + message.getRetryCount());
        }

        @FeatherListener(bindKey = "it.override", queueName = "custom.it.queue")
        public void onOverride(String payload) {
            OVERRIDE.add(payload);
        }

        @FeatherListener(bindKey = "it.declarative")
        public void onDeclarative(String payload) {
            DECLARATIVE.add(payload);
        }
    }

    // ==================== 测试配置：收集 SendFailureHandler 调用 ====================

    @TestConfiguration
    public static class TestConfig {

        static final AtomicInteger FAILURES = new AtomicInteger();

        @Bean
        SendFailureHandler testSendFailureHandler() {
            return context -> FAILURES.incrementAndGet();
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

/**
 * 声明式发布者测试接口：定义在 samples 主包下，启动时被 {@link FeatherPublisherRegistrar} 扫描注册。
 */
interface ItPublisher {

    @FeatherPublisher(routingKey = "it.declarative")
    void send(String payload);
}
