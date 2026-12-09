package io.kestra.plugin.kubernetes.shared;

import java.util.List;

import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.executions.TaskRun;
import io.kestra.core.models.flows.Flow;
import io.kestra.core.models.flows.State;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;

public final class TestRunContexts {
    private TestRunContexts() {
    }

    public static RunContext of(RunContextFactory runContextFactory) {
        var taskId = IdUtils.create();
        var task = new Task() {
            @Override
            public String getId() {
                return taskId;
            }

            @Override
            public String getType() {
                return "Task";
            }
        };
        var taskRun = TaskRun.builder()
            .id(IdUtils.create())
            .taskId(taskId)
            .flowId("test-flow")
            .namespace("test-ns")
            .executionId("test-execution")
            .state(new State().withState(State.Type.RUNNING))
            .build();
        var flow = Flow.builder().id("test-flow").namespace("test-ns").revision(1).tasks(List.of(task)).build();
        var execution = Execution.builder()
            .flowId("test-flow")
            .namespace("test-ns")
            .id("test-execution")
            .taskRunList(List.of(taskRun))
            .state(new State().withState(State.Type.RUNNING))
            .build();
        return runContextFactory.of(flow, task, execution, taskRun);
    }
}
