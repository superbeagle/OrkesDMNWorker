package io.embedded.c7.dmn;

import com.netflix.conductor.client.http.TaskClient;
import com.netflix.conductor.common.metadata.tasks.Task;
import com.netflix.conductor.common.metadata.tasks.TaskExecLog;
import com.netflix.conductor.common.metadata.tasks.TaskResult;
import com.netflix.conductor.common.metadata.tasks.TaskResult.Status;
import com.netflix.conductor.sdk.workflow.executor.WorkflowExecutor;
import com.netflix.conductor.sdk.workflow.task.WorkerTask;
import io.orkes.conductor.client.ApiClient;
import io.orkes.conductor.client.OrkesClients;

import org.camunda.bpm.dmn.engine.*;
import org.camunda.bpm.model.dmn.Dmn;
import org.camunda.bpm.model.dmn.DmnModelInstance;

import java.io.File;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class DMNWorker {
    public static void main(String[] args) {
        System.out.println("Starting workers");
        ApiClient apiClient = new ApiClient("<Your Server URL>","<Your Key ID>","<Your Secret>"); // If local then only URL is needed
        OrkesClients oc = new OrkesClients(apiClient);

        WorkflowExecutor executor = new WorkflowExecutor(
                oc.getTaskClient(),
                oc.getWorkflowClient(),
                oc.getMetadataClient(),
                10);

        executor.initWorkers("io.embedded.c7.dmn"); // Start all workers defined in packages
    }

    @WorkerTask("execute_dmn")
    public TaskResult execute_dmn(Task task) {
        System.out.println("Got an execute dmn task");
        System.out.println("Task is "+task.getTaskId());

        // Create and configure the DMN engine
        DmnEngineConfiguration configuration = DmnEngineConfiguration.createDefaultDmnEngineConfiguration();
        DmnEngine dmnEngine = configuration.buildEngine();
        DmnDecisionResult result = null;


        try {
            // Parse the DMN model
            File file = new File("src/main/resources/c7sample.dmn");
            DmnModelInstance dmnModelInstance = Dmn.readModelFromFile(file);

            // Parse the decision from the model
            DmnDecision decision = dmnEngine.parseDecision("Decision_0x706zz", dmnModelInstance);
            Map<String, Object> input = task.getInputData();

            Map<String, Object> variables = new HashMap<>();
            variables.put("amount", input.get("amount"));

            result = dmnEngine.evaluateDecision(decision, variables);

        } catch (Exception e) {
            System.err.println("Error executing DMN: " + e.getMessage());
            e.printStackTrace();
        }

        assert result != null;
        System.out.println(result.getFirst().get("result"));

        HashMap<String, String> output = new HashMap<>();
        output.put("execute_dmn", "OK");
        output.put("result", result.getFirst().get("result").toString());

        return outputVarsAndLogs(task, output);
    }

    private TaskResult outputVarsAndLogs(Task task, HashMap<String, String> output) {
        TaskResult result = new TaskResult(task);
        for (Map.Entry<String, String> entry : output.entrySet()) {
            result.getOutputData().put(entry.getKey(), entry.getValue());
        }

        result.setStatus(Status.COMPLETED);

        // Logging using TaskExecLog
        List<TaskExecLog> logs = new ArrayList<>();
        TaskExecLog log = new TaskExecLog();
        log.setLog("Log task "+task.getTaskId()+" using TaskExecLog");
        logs.add(log);
        result.setLogs(logs);

        return result;
    }
}