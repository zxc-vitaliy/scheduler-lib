package ru.sberbank.dttk.scheduler.lib.feign;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.*;
import jakarta.validation.Valid;
import ru.sberbank.dttk.schedulerlib.openapi.model.*;

@FeignClient(
        name = "dttkScheduler",
        url = "${dttk.scheduler.url:}"
)
public interface TaskClient {

    @PostMapping(value = "/v1/tasks/enqueue", consumes = "application/json", produces = "application/json")
    EnqueueResponse enqueue(@Valid @RequestBody EnqueueRequest body);

    @PostMapping(value = "/v1/tasks/lease", consumes = "application/json", produces = "application/json")
    LeaseResponse lease(@Valid @RequestBody LeaseRequest body);

    @PostMapping(value = "/v1/tasks/ack", consumes = "application/json")
    void ack(@Valid @RequestBody AckRequest body);

    @PostMapping(value = "/v1/tasks/nack", consumes = "application/json")
    void nack(@Valid @RequestBody NackRequest body);
}
