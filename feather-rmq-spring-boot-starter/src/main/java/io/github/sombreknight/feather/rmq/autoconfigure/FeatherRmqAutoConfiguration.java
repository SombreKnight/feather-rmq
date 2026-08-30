package io.github.sombreknight.feather.rmq.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sombreknight.feather.rmq.core.FeatherProducer;
import io.github.sombreknight.feather.rmq.core.FeatherPublisherFactory;
import io.github.sombreknight.feather.rmq.core.PublishReliabilityManager;
import io.github.sombreknight.feather.rmq.core.SendFailureHandler;
import io.github.sombreknight.feather.rmq.support.DefaultSendFailureHandler;
import io.github.sombreknight.feather.rmq.support.FeatherCodec;
import io.github.sombreknight.feather.rmq.support.FeatherListenerRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

/**
 * feather-rmq 自动配置。
 *
 * <p>当配置 {@code feather.rmq.enabled=true}（默认）时接管 RabbitMQ 连接、发送与声明式消费：
 * 自建 {@link CachingConnectionFactory}（与 {@code spring.rabbitmq.*} 独立），
 * 暴露 {@link FeatherProducer}（发送 API）与 {@link FeatherListenerRegistry}（扫描注册
 * {@code @FeatherListener} 声明式消费者）。</p>
 *
 * <p>装配顺序：{@code before = RabbitAutoConfiguration.class}，保证 feather 的连接工厂 /
 * RabbitAdmin / RabbitTemplate 先装配，行为唯一化——配置了 {@code feather.rmq.*} 时永远生效
 * feather 侧连接，{@code spring.rabbitmq.*} 仅在用户显式自定义 Bean 时生效。</p>
 *
 * @author sombreknight
 * @since 0.1.0
 */
@AutoConfiguration(before = RabbitAutoConfiguration.class)
@EnableConfigurationProperties(FeatherRmqProperties.class)
@Import(FeatherPublisherRegistrar.class)
@ConditionalOnClass({RabbitTemplate.class, CachingConnectionFactory.class})
@ConditionalOnProperty(prefix = "feather.rmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class FeatherRmqAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(FeatherRmqAutoConfiguration.class);

    /**
     * 框架自有连接工厂。
     */
    @Bean
    @ConditionalOnMissingBean(ConnectionFactory.class)
    public ConnectionFactory featherConnectionFactory(FeatherRmqProperties properties, Environment environment) {
        warnIfDualRabbitConfig(environment);
        CachingConnectionFactory factory = new CachingConnectionFactory();
        factory.setAddresses(properties.getAddresses());
        factory.setUsername(properties.getUsername());
        factory.setPassword(properties.getPassword());
        factory.setVirtualHost(properties.getVirtualHost());
        if (properties.isPublisherConfirms()) {
            factory.setPublisherConfirmType(CachingConnectionFactory.ConfirmType.CORRELATED);
            factory.setPublisherReturns(true);
        }
        return factory;
    }

    @Bean
    @ConditionalOnMissingBean(RabbitAdmin.class)
    public RabbitAdmin featherRabbitAdmin(ConnectionFactory connectionFactory) {
        RabbitAdmin admin = new RabbitAdmin(connectionFactory);
        admin.setAutoStartup(true);
        return admin;
    }

    @Bean
    @ConditionalOnMissingBean(RabbitTemplate.class)
    public RabbitTemplate featherRabbitTemplate(ConnectionFactory connectionFactory) {
        // confirm / returns 回调由 PublishReliabilityManager 装配（避免 template 与 manager 循环依赖）
        return new RabbitTemplate(connectionFactory);
    }

    @Bean
    public FeatherCodec featherCodec(ObjectProvider<ObjectMapper> objectMapperProvider) {
        return new FeatherCodec(objectMapperProvider.getIfAvailable(ObjectMapper::new));
    }

    /**
     * 发送失败兜底 SPI 默认实现（error 日志）；业务方可注册自定义 Bean 覆盖（落库/告警）。
     */
    @Bean
    @ConditionalOnMissingBean(SendFailureHandler.class)
    public SendFailureHandler featherSendFailureHandler() {
        return new DefaultSendFailureHandler();
    }

    /**
     * 发布者确认可靠性管理器：开启 {@code feather.rmq.publisher-confirms=true} 时装配。
     * 初始化时在 RabbitTemplate 上设置 mandatory + confirm/returns 回调，并启动超时扫描。
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnProperty(prefix = "feather.rmq", name = "publisher-confirms", havingValue = "true")
    public PublishReliabilityManager featherPublishReliabilityManager(RabbitTemplate rabbitTemplate,
                                                                     SendFailureHandler sendFailureHandler,
                                                                     FeatherRmqProperties properties) {
        PublishReliabilityManager manager = new PublishReliabilityManager(rabbitTemplate, sendFailureHandler,
                properties.getPublisherConfirmTimeout(), properties.getPublisherRetryMax(),
                properties.getPublisherRetryBaseDelay());
        rabbitTemplate.setMandatory(true);
        rabbitTemplate.setConfirmCallback(manager::onConfirm);
        rabbitTemplate.setReturnsCallback(returns -> manager.onReturn(returns.getMessage(),
                returns.getExchange(), returns.getRoutingKey(), returns.getReplyText()));
        manager.start();
        return manager;
    }

    @Bean
    @ConditionalOnMissingBean(FeatherProducer.class)
    public FeatherProducer featherProducer(RabbitTemplate rabbitTemplate, RabbitAdmin rabbitAdmin,
                                           FeatherCodec featherCodec, FeatherRmqProperties properties,
                                           Environment environment,
                                           ObjectProvider<PublishReliabilityManager> reliabilityManagerProvider) {
        return new FeatherProducer(rabbitTemplate, rabbitAdmin, featherCodec, resolveAppName(properties, environment),
                reliabilityManagerProvider.getIfAvailable(), properties.getQueueType());
    }

    @Bean
    @ConditionalOnMissingBean(FeatherPublisherFactory.class)
    public FeatherPublisherFactory featherPublisherFactory(FeatherProducer featherProducer) {
        return new FeatherPublisherFactory(featherProducer);
    }

    @Bean
    @ConditionalOnMissingBean(FeatherListenerRegistry.class)
    public FeatherListenerRegistry featherListenerRegistry(ApplicationContext applicationContext,
                                                           ConnectionFactory connectionFactory,
                                                           RabbitAdmin rabbitAdmin,
                                                           FeatherCodec featherCodec,
                                                           FeatherProducer featherProducer,
                                                           FeatherRmqProperties properties,
                                                           Environment environment) {
        return new FeatherListenerRegistry(applicationContext, connectionFactory, rabbitAdmin, featherCodec,
                featherProducer, resolveAppName(properties, environment), properties.getQueueType());
    }

    /**
     * 应用名解析：{@code feather.rmq.application-name} 优先，其次 {@code spring.application.name}。
     */
    private static String resolveAppName(FeatherRmqProperties properties, Environment environment) {
        if (StringUtils.hasText(properties.getApplicationName())) {
            return properties.getApplicationName();
        }
        String springName = environment.getProperty("spring.application.name");
        if (StringUtils.hasText(springName)) {
            return springName;
        }
        throw new IllegalStateException(
                "feather.rmq.application-name is required (or set spring.application.name).");
    }

    /**
     * 双配置检测：工程同时配置了 {@code spring.rabbitmq.*} 时打 WARN，提示生效的是 feather 侧连接。
     */
    private static void warnIfDualRabbitConfig(Environment environment) {
        boolean hasSpringRabbitConfig = environment.containsProperty("spring.rabbitmq.addresses")
                || environment.containsProperty("spring.rabbitmq.host")
                || environment.containsProperty("spring.rabbitmq.port");
        if (hasSpringRabbitConfig) {
            log.warn("feather-rmq: detected spring.rabbitmq.* configuration alongside feather.rmq.*. "
                    + "feather-rmq uses its own connection factory (feather.rmq.*) and "
                    + "does NOT read spring.rabbitmq.*; remove the spring.rabbitmq.* settings "
                    + "to avoid confusion.");
        }
    }
}
