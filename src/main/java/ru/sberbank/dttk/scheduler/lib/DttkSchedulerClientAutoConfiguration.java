package ru.sberbank.dttk.scheduler.lib;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.cloud.openfeign.EnableFeignClients;
import org.springframework.context.annotation.Bean;
import org.springframework.util.StringUtils;
import ru.sberbank.dttk.scheduler.lib.consume.TaskHandler;
import ru.sberbank.dttk.scheduler.lib.consume.TaskSubscriber;
import ru.sberbank.dttk.scheduler.lib.feign.TaskClient;
import ru.sberbank.dttk.scheduler.lib.produce.TaskPublisher;
import ru.sberbank.dttk.scheduler.lib.props.DttkSchedulerClientProperties;
import ru.sberbank.dttk.scheduler.lib.util.BackoffPolicy;
import ru.sberbank.dttk.scheduler.lib.util.Payloads;

import java.util.Optional;
import java.util.UUID;

@AutoConfiguration
@EnableConfigurationProperties(DttkSchedulerClientProperties.class)
@EnableFeignClients(clients = TaskClient.class)
@ConditionalOnClass(TaskClient.class)
public class DttkSchedulerClientAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public Payloads payloads(ObjectMapper mapper) {
        return new Payloads(mapper);
    }

    @Bean
    @ConditionalOnMissingBean
    public TaskPublisher taskPublisher(TaskClient api) {
        return new TaskPublisher(api);
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnBean(TaskHandler.class)
    @ConditionalOnProperty(prefix = "dttk.scheduler", name = "subscriber-enabled", havingValue = "true")
    public TaskSubscriber taskSubscriber(TaskClient api,
                                         TaskHandler handler,
                                         DttkSchedulerClientProperties p) {

        String workerId = StringUtils.hasText(p.getWorkerId())
                ? p.getWorkerId()
                : defaultWorkerId();

        BackoffPolicy backoff = new BackoffPolicy(
                p.getBackoffMin(), p.getBackoffMax(), p.getBackoffFactor(), p.getBackoffJitter());

        return new TaskSubscriber(
                api,
                workerId,
                p.getBatchSize(),
                p.getLeaseTtlSec(),
                p.getConcurrency(),
                backoff,
                handler,
                p.getTaskTypes()
        );
    }

    private static String defaultWorkerId() {
        String host = Optional.ofNullable(System.getenv("HOSTNAME"))
                .orElseGet(() -> Optional.ofNullable(System.getenv("COMPUTERNAME")).orElse("local"));
        return host + "-" + UUID.randomUUID();
    }
}
