package io.github.sombreknight.feather.rmq.support;

import io.github.sombreknight.feather.rmq.core.SendFailureHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 发送失败默认兜底：重发耗尽后打 error 日志（含 traceId / exchange / routingKey / 失败原因）。
 *
 * <p>业务方需要落库 / 告警时自行注册 {@code SendFailureHandler} Bean 覆盖默认实现。</p>
 *
 * @author sombreknight
 * @since 1.0.0
 */
public class DefaultSendFailureHandler implements SendFailureHandler {

    private static final Logger log = LoggerFactory.getLogger(DefaultSendFailureHandler.class);

    @Override
    public void onFailure(SendFailureContext context) {
        log.error("feather-rmq: message send failed permanently. correlationId={}, exchange={}, routingKey={}, "
                        + "reason={}, attempts={}. Please check broker state or register a SendFailureHandler "
                        + "bean for alerting/persistence.",
                context.correlationId(), context.exchange(), context.routingKey(),
                context.reason(), context.attempts());
    }
}
