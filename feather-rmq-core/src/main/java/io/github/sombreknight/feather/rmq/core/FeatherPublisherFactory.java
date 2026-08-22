package io.github.sombreknight.feather.rmq.core;

import io.github.sombreknight.feather.rmq.annotation.FeatherPublisher;
import io.github.sombreknight.feather.rmq.annotation.FeatherRoute;
import io.github.sombreknight.feather.rmq.exception.FeatherRmqException;
import org.springframework.util.StringUtils;

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 声明式发布者代理工厂：为标注 {@link FeatherPublisher} 的接口生成 JDK 动态代理，
 * 代理内部委托给 {@link FeatherProducer}。
 *
 * @author sombreknight
 * @since 0.2.0
 */
public class FeatherPublisherFactory {

    private static final Pattern DURATION_PATTERN = Pattern.compile("(\\d+)(d|h|m|s|ms)");

    private final FeatherProducer producer;

    public FeatherPublisherFactory(FeatherProducer producer) {
        this.producer = producer;
    }

    /**
     * 为发布者接口创建代理实例。
     *
     * @throws FeatherRmqException 接口未标注 {@link FeatherPublisher}、方法未标注
     *                             {@link FeatherRoute}、方法非 void 或参数个数不为 1 时抛出
     */
    @SuppressWarnings("unchecked")
    public <T> T create(Class<T> publisherInterface) {
        FeatherPublisher publisher = publisherInterface.getAnnotation(FeatherPublisher.class);
        if (publisher == null) {
            throw new FeatherRmqException("@FeatherPublisher required on interface: " + publisherInterface.getName());
        }
        return (T) Proxy.newProxyInstance(
                publisherInterface.getClassLoader(),
                new Class<?>[]{publisherInterface},
                (proxy, method, args) -> invoke(publisher, method, args));
    }

    private Object invoke(FeatherPublisher publisher, Method method, Object[] args) {
        if (method.isDefault() || method.getDeclaringClass() == Object.class) {
            return null;
        }
        FeatherRoute route = method.getAnnotation(FeatherRoute.class);
        if (route == null) {
            throw new FeatherRmqException("@FeatherRoute required on method: " + method);
        }
        if (method.getReturnType() != void.class) {
            throw new FeatherRmqException("publisher method must return void: " + method);
        }
        if (args == null || args.length != 1) {
            throw new FeatherRmqException("publisher method must have exactly one payload argument: " + method);
        }
        Object payload = args[0];
        String routingKey = route.value();
        if (StringUtils.hasText(route.delay())) {
            producer.delay(routingKey, payload, parseDuration(route.delay()));
        } else if (publisher.type() == ExchangeType.TOPIC) {
            producer.topic(routingKey, payload);
        } else {
            producer.direct(routingKey, payload);
        }
        return null;
    }

    /**
     * 解析 d/h/m/s/ms 后缀的时长，如 "30s"、"5m"、"1h"、"500ms"、"2d"。
     */
    static Duration parseDuration(String text) {
        Matcher matcher = DURATION_PATTERN.matcher(text.trim());
        if (!matcher.matches()) {
            throw new FeatherRmqException("invalid delay duration: " + text
                    + " (supported suffixes: d/h/m/s/ms, e.g. 30s, 5m, 1h)");
        }
        long value = Long.parseLong(matcher.group(1));
        return switch (matcher.group(2)) {
            case "d" -> Duration.ofDays(value);
            case "h" -> Duration.ofHours(value);
            case "m" -> Duration.ofMinutes(value);
            case "s" -> Duration.ofSeconds(value);
            case "ms" -> Duration.ofMillis(value);
            default -> throw new FeatherRmqException("invalid delay duration: " + text);
        };
    }
}
