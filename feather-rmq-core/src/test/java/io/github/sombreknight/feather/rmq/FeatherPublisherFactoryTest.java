package io.github.sombreknight.feather.rmq;

import io.github.sombreknight.feather.rmq.annotation.FeatherPublisher;
import io.github.sombreknight.feather.rmq.core.ExchangeType;
import io.github.sombreknight.feather.rmq.core.FeatherProducer;
import io.github.sombreknight.feather.rmq.core.FeatherPublisherFactory;
import io.github.sombreknight.feather.rmq.exception.FeatherRmqException;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * {@link FeatherPublisherFactory}：方法签名校验（启动期 fail-fast）+ 代理转发。
 */
class FeatherPublisherFactoryTest {

    private final FeatherProducer producer = mock(FeatherProducer.class);
    private final FeatherPublisherFactory factory = new FeatherPublisherFactory(producer);

    // ==================== 合法接口 ====================

    interface ValidPublisher {
        @FeatherPublisher(routingKey = "order.created")
        void created(String payload);

        @FeatherPublisher(routingKey = "order.created", delay = "5s")
        void createdLater(String payload);

        @FeatherPublisher(type = ExchangeType.TOPIC, routingKey = "order.paid")
        void paid(String payload, Map<String, Object> headers);
    }

    @Test
    void proxyForwardsToProducerWithRouteAttributes() {
        ValidPublisher publisher = factory.create(ValidPublisher.class);

        publisher.created("e1");
        verify(producer).send(eq(ExchangeType.DIRECT), eq("order.created"), eq("e1"), eq(null), eq(null));

        publisher.createdLater("e2");
        verify(producer).send(eq(ExchangeType.DIRECT), eq("order.created"), eq("e2"),
                eq(Duration.ofSeconds(5)), eq(null));

        publisher.paid("e3", Map.of("x-biz-source", "web"));
        verify(producer).send(eq(ExchangeType.TOPIC), eq("order.paid"), eq("e3"), eq(null),
                eq(Map.of("x-biz-source", "web")));
    }

    // ==================== 非法签名：创建时即抛异常 ====================

    interface NonVoidPublisher {
        @FeatherPublisher(routingKey = "x")
        String publish(String payload);
    }

    interface TooManyParamsPublisher {
        @FeatherPublisher(routingKey = "x")
        void publish(String payload, Map<String, Object> headers, String extra);
    }

    interface MissingRoutingKeyPublisher {
        @FeatherPublisher(routingKey = "")
        void publish(String payload);
    }

    interface BadHeadersParamPublisher {
        @FeatherPublisher(routingKey = "x")
        void publish(String payload, String notHeaders);
    }

    interface BadDelayPublisher {
        @FeatherPublisher(routingKey = "x", delay = "abc")
        void publish(String payload);
    }

    interface ZeroParamsPublisher {
        @FeatherPublisher(routingKey = "x")
        void publish();
    }

    @Test
    void rejectsNonVoidMethod() {
        assertThatThrownBy(() -> factory.create(NonVoidPublisher.class))
                .isInstanceOf(FeatherRmqException.class)
                .hasMessageContaining("must return void");
    }

    @Test
    void rejectsTooManyParams() {
        assertThatThrownBy(() -> factory.create(TooManyParamsPublisher.class))
                .isInstanceOf(FeatherRmqException.class)
                .hasMessageContaining("1 payload argument");
    }

    @Test
    void rejectsZeroParams() {
        assertThatThrownBy(() -> factory.create(ZeroParamsPublisher.class))
                .isInstanceOf(FeatherRmqException.class)
                .hasMessageContaining("1 payload argument");
    }

    @Test
    void rejectsMissingRoutingKey() {
        assertThatThrownBy(() -> factory.create(MissingRoutingKeyPublisher.class))
                .isInstanceOf(FeatherRmqException.class)
                .hasMessageContaining("routingKey is required");
    }

    @Test
    void rejectsNonMapHeadersParam() {
        assertThatThrownBy(() -> factory.create(BadHeadersParamPublisher.class))
                .isInstanceOf(FeatherRmqException.class)
                .hasMessageContaining("Map<String,Object>");
    }

    @Test
    void rejectsInvalidDelayFormat() {
        assertThatThrownBy(() -> factory.create(BadDelayPublisher.class))
                .isInstanceOf(FeatherRmqException.class)
                .hasMessageContaining("invalid delay duration");
    }

    // ==================== 注解缺失 ====================

    interface UnannotatedMethodPublisher {
        void publish(String payload);
    }

    @Test
    void createSucceedsForUnannotatedInterfaceButInvokeFails() {
        // 接口没有发布方法：create 不校验（无发布方法），invoke 时抛错
        UnannotatedMethodPublisher publisher = factory.create(UnannotatedMethodPublisher.class);
        assertThatThrownBy(() -> publisher.publish("x"))
                .isInstanceOf(FeatherRmqException.class)
                .hasMessageContaining("@FeatherPublisher required");
    }

    @Test
    void parseDurationSupportsSuffixes() {
        org.junit.jupiter.api.Assertions.assertEquals(Duration.ofMinutes(5), FeatherPublisherFactory.parseDuration("5m"));
        org.junit.jupiter.api.Assertions.assertEquals(Duration.ofHours(1), FeatherPublisherFactory.parseDuration("1h"));
        org.junit.jupiter.api.Assertions.assertEquals(Duration.ofMillis(500), FeatherPublisherFactory.parseDuration("500ms"));
        org.junit.jupiter.api.Assertions.assertEquals(Duration.ofDays(2), FeatherPublisherFactory.parseDuration("2d"));
        org.junit.jupiter.api.Assertions.assertEquals(Duration.ofSeconds(30), FeatherPublisherFactory.parseDuration(" 30s "));
    }

    @Test
    void defaultMethodsAndObjectMethodsDoNotTouchProducer() {
        interface WithDefaults {
            @FeatherPublisher(routingKey = "x")
            void publish(String payload);

            default String helper() {
                return "helper";
            }
        }
        WithDefaults publisher = factory.create(WithDefaults.class);
        // default / Object 方法不参与发布（不触发 producer）；调用返回 null
        org.junit.jupiter.api.Assertions.assertNull(publisher.helper());
        org.junit.jupiter.api.Assertions.assertNotNull(publisher.toString());
        verify(producer, org.mockito.Mockito.never()).send(any(), any(), any(), any(), any());
    }
}
