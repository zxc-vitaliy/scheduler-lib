package ru.sberbank.dttk.scheduler.lib.produce;

import ru.sberbank.dttk.scheduler.lib.feign.TaskClient;
import ru.sberbank.dttk.schedulerlib.openapi.model.EnqueueRequest;
import ru.sberbank.dttk.schedulerlib.openapi.model.EnqueueResponse;
import ru.sberbank.dttk.schedulerlib.openapi.model.EnqueueTask;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public record TaskPublisher(TaskClient api) {

    public List<UUID> publish(List<EnqueueTask> tasks) {
        EnqueueRequest req = new EnqueueRequest().tasks(tasks);
        EnqueueResponse resp = api.enqueue(req);
        return resp.getIds();
    }

    public UUID publishOne(int priority,
                           String taskType,
                           Map<String, Object> payload) {
        EnqueueTask t = new EnqueueTask()
                .priority(priority)
                .payload(payload)
                .type(taskType)
                .visibleAfter(OffsetDateTime.now());
        return publish(List.of(t)).get(0);
    }
}

