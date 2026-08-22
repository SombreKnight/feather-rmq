package io.github.sombreknight.feather.rmq.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sombreknight.feather.rmq.core.FeatherProducer;
import io.github.sombreknight.feather.rmq.core.FeatherPublisherFactory;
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
 * @author sombreknight
 * @since 0.1.0
 */
@AutoConfiguration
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
    public ConnectionFactory featherConnectionFactory(FeatherRmqProperties properties) {
        CachingConnectionFactory factory = new CachingConnectionFactory();
        factory.setAddresses(properties.getAddresses());
        factory.setUsername(properties.getUsername());
        factory.setPassword(properties.getPassword());
        factory.setVirtualHost(properties.getVirtualHost());
        if (properties.isPublisherConfirms()) {
            factory.setPublisherConfirmType(CachingConnectionFactory.ConfirmType.CORRELATED);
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
    public RabbitTemplate featherRabbitTemplate(ConnectionFactory connectionFactory, FeatherRmqProperties properties) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        if (properties.isPublisherConfirms()) {
            template.setConfirmCallback((correlationData, ack, cause) -> {
                if (!ack) {
                    log.warn("feather-rmq: message nack. traceId={}, cause={}",
                            correlationData == null ? null : correlationData.getId(), cause);
                }
            });
        }
        return template;
    }

    @Bean
    public FeatherCodec featherCodec(ObjectProvider<ObjectMapper> objectMapperProvider) {
        return new FeatherCodec(objectMapperProvider.getIfAvailable(ObjectMapper::new));
    }

    @Bean
    @ConditionalOnMissingBean(FeatherProducer.class)
    public FeatherProducer featherProducer(RabbitTemplate rabbitTemplate, RabbitAdmin rabbitAdmin,
                                           FeatherCodec featherCodec, FeatherRmqProperties properties,
                                           Environment environment) {
        return new FeatherProducer(rabbitTemplate, rabbitAdmin, featherCodec, resolveAppName(properties, environment));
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
                featherProducer, resolveAppName(properties, environment));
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
}
