package io.github.sombreknight.feather.rmq.autoconfigure;

import io.github.sombreknight.feather.rmq.annotation.FeatherPublisher;
import io.github.sombreknight.feather.rmq.core.FeatherPublisherFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.beans.factory.support.BeanNameGenerator;
import org.springframework.beans.factory.support.RootBeanDefinition;
import org.springframework.boot.autoconfigure.AutoConfigurationPackages;
import org.springframework.context.annotation.ImportBeanDefinitionRegistrar;
import org.springframework.context.annotation.ClassPathScanningCandidateComponentProvider;
import org.springframework.core.type.AnnotationMetadata;
import org.springframework.core.type.filter.AnnotationTypeFilter;
import org.springframework.util.StringUtils;

import java.util.Set;

/**
 * 声明式发布者注册器：扫描主类所在包中标注 {@link FeatherPublisher} 的接口，
 * 为其注册代理 BeanDefinition（实例化时经 {@link FeatherPublisherFactory} 生成 JDK 代理）。
 *
 * <p>以 {@code @Import} 方式挂在自动配置类上（ImportBeanDefinitionRegistrar），
 * 保证在普通 Bean 创建前完成注册，使用者可在任意 Bean 中注入发布者接口。
 * （不能注册为 BeanDefinitionRegistryPostProcessor——auto-configuration 的处理时机太晚。）</p>
 *
 * @author sombreknight
 * @since 0.2.0
 */
public class FeatherPublisherRegistrar implements ImportBeanDefinitionRegistrar {

    private static final Logger log = LoggerFactory.getLogger(FeatherPublisherRegistrar.class);

    @Override
    public void registerBeanDefinitions(AnnotationMetadata importingClassMetadata,
                                        BeanDefinitionRegistry registry,
                                        BeanNameGenerator importBeanNameGenerator) {
        if (!(registry instanceof BeanFactory beanFactory)) {
            log.warn("feather-rmq: registry is not a BeanFactory, @FeatherPublisher scanning skipped.");
            return;
        }
        if (!AutoConfigurationPackages.has(beanFactory)) {
            log.warn("feather-rmq: AutoConfigurationPackages not found, @FeatherPublisher scanning skipped. "
                    + "Please ensure @SpringBootApplication is present.");
            return;
        }
        String basePackage = AutoConfigurationPackages.get(beanFactory).stream()
                .findFirst()
                .orElse(null);
        if (!StringUtils.hasText(basePackage)) {
            log.warn("feather-rmq: no base package for @FeatherPublisher scanning.");
            return;
        }

        // 默认 isCandidateComponent 会过滤掉不继承其他接口的顶层接口，这里只认接口本身
        ClassPathScanningCandidateComponentProvider scanner =
                new ClassPathScanningCandidateComponentProvider(false) {
                    @Override
                    protected boolean isCandidateComponent(
                            org.springframework.beans.factory.annotation.AnnotatedBeanDefinition beanDefinition) {
                        return beanDefinition.getMetadata().isInterface();
                    }
                };
        scanner.addIncludeFilter(new AnnotationTypeFilter(FeatherPublisher.class));

        Set<org.springframework.beans.factory.config.BeanDefinition> candidates =
                scanner.findCandidateComponents(basePackage);
        for (org.springframework.beans.factory.config.BeanDefinition candidate : candidates) {
            String className = candidate.getBeanClassName();
            if (className == null) {
                continue;
            }
            Class<?> publisherInterface;
            try {
                publisherInterface = Class.forName(className);
            } catch (ClassNotFoundException e) {
                log.warn("feather-rmq: cannot load publisher interface {}", className, e);
                continue;
            }
            if (!publisherInterface.isInterface()) {
                continue;
            }
            String beanName = StringUtils.uncapitalize(publisherInterface.getSimpleName());
            // supplier 延迟到 Bean 实例化时执行（此时容器已就绪，可安全获取 FeatherPublisherFactory）
            RootBeanDefinition definition = new RootBeanDefinition(publisherInterface);
            definition.setInstanceSupplier(() ->
                    beanFactory.getBean(FeatherPublisherFactory.class).create(publisherInterface));
            registry.registerBeanDefinition(beanName, definition);
            log.info("feather-rmq: publisher interface registered. name={}, interface={}", beanName, className);
        }
    }
}
