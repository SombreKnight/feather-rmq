package io.github.sombreknight.feather.rmq.autoconfigure;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.beans.factory.support.DefaultBeanNameGenerator;
import org.springframework.boot.autoconfigure.AutoConfigurationPackages;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link FeatherPublisherRegistrar}：扫描"含 @FeatherPublisher 方法的接口"并注册代理 BeanDefinition。
 */
class FeatherPublisherRegistrarTest {

    @Test
    void scansInterfacesWithAnnotatedMethodsOnly() {
        DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
        AutoConfigurationPackages.register(beanFactory, "io.github.sombreknight.feather.rmq.testscan");

        new FeatherPublisherRegistrar().registerBeanDefinitions(null, (BeanDefinitionRegistry) beanFactory,
                new DefaultBeanNameGenerator());

        // 接口被注册（bean 名 = 接口名首字母小写）
        assertThat(beanFactory.containsBeanDefinition("orderPublisher")).isTrue();
        // 普通类（非接口）的方法标注解不注册
        assertThat(beanFactory.containsBeanDefinition("notAnInterface")).isFalse();
    }
}
