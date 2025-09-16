package ru.sberbank.dttk.scheduler.lib.consume;

import ru.sberbank.dttk.schedulerlib.openapi.model.TaskDto;

import java.util.List;

public interface TaskHandler {
    default List<String> subscribedTypes() {
        return List.of();
    }

    Result handle(TaskDto task) throws Exception;

    record Result(boolean ok, String errorCode, String errorMessage) {
        public static Result success() { return new Result(true, null, null); }
        public static Result failure(String code, String msg) { return new Result(false, code, msg); }
    }
}
