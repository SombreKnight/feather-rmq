package io.github.sombreknight.feather.rmq.core;

import io.github.sombreknight.feather.rmq.annotation.FeatherPublisher;
import io.github.sombreknight.feather.rmq.exception.FeatherRmqException;
import org.springframework.util.StringUtils;

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 声明式发布者代理工厂：为含 {@link FeatherPublisher} 方法的接口生成 JDK 动态代理，
 * 代理内部委托给 {@link FeatherProducer}。
 *
 * <p>代理创建时即对全部发布方法做签名校验（非 void / 参数 1~2 个 / routingKey 非空 /
 * delay 格式合法），配置错误在启动期 fail-fast，而不是线上第一次发消息才暴露。</p>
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
     * 为发布者接口创建代理实例，并在创建时校验接口全部发布方法。
     *
     * @throws FeatherRmqException 发布方法签名非法时抛出
     */
    @SuppressWarnings("unchecked")
    public <T> T create(Class<T> publisherInterface) {
        for (Method method : publisherInterface.getDeclaredMethods()) {
            FeatherPublisher publish = method.getAnnotation(FeatherPublisher.class);
            if (publish == null) {
                continue;
            }
            validate(publisherInterface, method, publish);
        }
        return (T) Proxy.newProxyInstance(
                publisherInterface.getClassLoader(),
                new Class<?>[]{publisherInterface},
                (proxy, method, args) -> invoke(proxy, method, args));
    }

    private void validate(Class<?> publisherInterface, Method method, FeatherPublisher publish) {
        String where = publisherInterface.getName() + "#" + method.getName();
        if (!StringUtils.hasText(publish.routingKey())) {
            throw new FeatherRmqException("@FeatherPublisher routingKey is required: " + where);
        }
        if (method.getReturnType() != void.class) {
            throw new FeatherRmqException("publisher method must return void: " + where);
        }
        if (method.getParameterCount() < 1 || method.getParameterCount() > 2) {
            throw new FeatherRmqException("publisher method must have 1 payload argument "
                    + "(optionally a 2nd Map<String,Object> headers argument): " + where);
        }
        if (method.getParameterCount() == 2) {
            Class<?> second = method.getParameterTypes()[1];
            if (second != Map.class) {
                throw new FeatherRmqException("publisher method 2nd argument must be Map<String,Object> headers: " + where);
            }
        }
        if (StringUtils.hasText(publish.delay())) {
            parseDuration(publish.delay()); // 非法格式立即抛异常
        }
    }

    private Object invoke(Object proxy, Method method, Object[] args) {
        if (method.isDefault()) {
            // default 方法不参与发布，直接返回（不触发 producer）
            return null;
        }
        if (method.getDeclaringClass() == Object.class) {
            return handleObjectMethod(proxy, method, args);
        }
        FeatherPublisher publish = method.getAnnotation(FeatherPublisher.class);
        if (publish == null) {
            throw new FeatherRmqException("@FeatherPublisher required on method: " + method);
        }
        Object payload = args[0];
        @SuppressWarnings("unchecked")
        Map<String, Object> headers = args.length == 2 ? (Map<String, Object>) args[1] : null;
        String routingKey = publish.routingKey();
        if (StringUtils.hasText(publish.delay())) {
            producer.send(publish.type(), routingKey, payload, parseDuration(publish.delay()), headers);
        } else {
            producer.send(publish.type(), routingKey, payload, null, headers);
        }
        return null;
    }

    private Object handleObjectMethod(Object proxy, Method method, Object[] args) {
        return switch (method.getName()) {
            case "toString" -> proxy.getClass().getName() + "@" + Integer.toHexString(System.identityHashCode(proxy));
            case "hashCode" -> System.identityHashCode(proxy);
            case "equals" -> proxy == args[0];
            default -> null;
        };
    }

    /**
     * 解析 d/h/m/s/ms 后缀的时长，如 "30s"、"5m"、"1h"、"500ms"、"2d"。
     */
    public static Duration parseDuration(String text) {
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
