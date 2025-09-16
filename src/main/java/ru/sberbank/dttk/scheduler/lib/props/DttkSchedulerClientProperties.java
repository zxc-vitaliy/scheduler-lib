package ru.sberbank.dttk.scheduler.lib.props;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.List;

@Getter
@Setter
@ConfigurationProperties(prefix = "dttk.scheduler")
public class DttkSchedulerClientProperties {
    private String workerId;
    private int batchSize = 100;
    private int leaseTtlSec = 60;
    private int concurrency = Math.max(2, Runtime.getRuntime().availableProcessors());
    private Duration backoffMin = Duration.ofMillis(200);
    private Duration backoffMax = Duration.ofSeconds(5);
    private double backoffFactor = 2.0;
    private double backoffJitter = 0.2;
    private List<String> taskTypes;
}

