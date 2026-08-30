package io.github.sombreknight.feather.rmq.autoconfigure;

import io.github.sombreknight.feather.rmq.core.FeatherProducer;
import io.github.sombreknight.feather.rmq.core.FeatherPublisherFactory;
import io.github.sombreknight.feather.rmq.core.PublishReliabilityManager;
import io.github.sombreknight.feather.rmq.core.QueueType;
import io.github.sombreknight.feather.rmq.core.SendFailureHandler;
import io.github.sombreknight.feather.rmq.support.FeatherCodec;
import io.github.sombreknight.feather.rmq.support.FeatherListenerRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link FeatherRmqAutoConfiguration} 装配行为。
 */
class FeatherRmqAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(FeatherRmqAutoConfiguration.class));

    @Test
    void defaultConfigAssemblesCoreBeans() {
        runner.withPropertyValues("spring.application.name=test-app")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(FeatherProducer.class);
                    assertThat(context).hasSingleBean(FeatherPublisherFactory.class);
                    assertThat(context).hasSingleBean(FeatherCodec.class);
                    assertThat(context).hasSingleBean(FeatherListenerRegistry.class);
                    assertThat(context).hasSingleBean(ConnectionFactory.class);
                    assertThat(context).hasSingleBean(RabbitAdmin.class);
                    assertThat(context).hasSingleBean(RabbitTemplate.class);
                    // 默认不开启可靠性补偿
                    assertThat(context).doesNotHaveBean(PublishReliabilityManager.class);
                });
    }

    @Test
    void publisherConfirmsEnablesReliabilityChain() {
        runner.withPropertyValues("spring.application.name=test-app", "feather.rmq.publisher-confirms=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(PublishReliabilityManager.class);
                    assertThat(context).hasSingleBean(SendFailureHandler.class);
                });
    }

    @Test
    void userDefinedSendFailureHandlerWins() {
        runner.withPropertyValues("spring.application.name=test-app", "feather.rmq.publisher-confirms=true")
                .withBean("customSendFailureHandler", SendFailureHandler.class,
                        () -> context -> { })
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(SendFailureHandler.class);
                    assertThat(context).getBean(SendFailureHandler.class)
                            .isNotInstanceOf(io.github.sombreknight.feather.rmq.support.DefaultSendFailureHandler.class);
                });
    }

    @Test
    void disabledByProperty() {
        runner.withPropertyValues("spring.application.name=test-app", "feather.rmq.enabled=false")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(FeatherProducer.class);
                });
    }

    @Test
    void missingAppNameFailsFast() {
        runner.run(context -> assertThat(context).hasFailed());
    }

    @Test
    void springRabbitConfigPresentStillAssemblesFeather() {
        // 同时配置 spring.rabbitmq.*：feather 侧仍正常装配（feather 优先），不因双配置而失败
        runner.withPropertyValues("spring.application.name=test-app", "spring.rabbitmq.host=somewhere", "spring.rabbitmq.port=5672")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(FeatherProducer.class);
                });
    }

    @Test
    void queueTypeDefaultsToClassic() {
        runner.withPropertyValues("spring.application.name=test-app")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(FeatherProducer.class);
                    FeatherProducer producer = context.getBean(FeatherProducer.class);
                    assertThat((QueueType) ReflectionTestUtils.getField(producer, "queueType"))
                            .isEqualTo(QueueType.CLASSIC);
                    FeatherListenerRegistry registry = context.getBean(FeatherListenerRegistry.class);
                    assertThat((QueueType) ReflectionTestUtils.getField(registry, "queueType"))
                            .isEqualTo(QueueType.CLASSIC);
                });
    }

    @Test
    void queueTypePropertyMapsToQuorum() {
        runner.withPropertyValues("spring.application.name=test-app", "feather.rmq.queue-type=quorum")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    FeatherProducer producer = context.getBean(FeatherProducer.class);
                    assertThat((QueueType) ReflectionTestUtils.getField(producer, "queueType"))
                            .isEqualTo(QueueType.QUORUM);
                    FeatherListenerRegistry registry = context.getBean(FeatherListenerRegistry.class);
                    assertThat((QueueType) ReflectionTestUtils.getField(registry, "queueType"))
                            .isEqualTo(QueueType.QUORUM);
                });
    }
}
