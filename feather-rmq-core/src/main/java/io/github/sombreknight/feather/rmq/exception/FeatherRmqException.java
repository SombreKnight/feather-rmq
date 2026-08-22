package io.github.sombreknight.feather.rmq.exception;

/**
 * feather-rmq 统一异常。
 *
 * @author sombreknight
 * @since 0.1.0
 */
public class FeatherRmqException extends RuntimeException {

    public FeatherRmqException(String message) {
        super(message);
    }

    public FeatherRmqException(String message, Throwable cause) {
        super(message, cause);
    }
}
