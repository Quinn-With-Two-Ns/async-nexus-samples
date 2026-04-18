package internal

import (
	"time"

	"go.temporal.io/sdk/workflow"
)

// CallerWorkflow invokes the greet Nexus operation and returns the result.
func CallerWorkflow(ctx workflow.Context, name string) (GreetOutput, error) {
	nexusClient := workflow.NewNexusClient(NexusEndpoint, NexusService)

	fut := nexusClient.ExecuteOperation(ctx, GreetOp, GreetInput{Name: name}, workflow.NexusOperationOptions{
		ScheduleToCloseTimeout: 5 * time.Minute,
	})

	var exec workflow.NexusOperationExecution
	if err := fut.GetNexusOperationExecution().Get(ctx, &exec); err != nil {
		return GreetOutput{}, err
	}
	workflow.GetLogger(ctx).Info("Nexus operation started", "operationToken", exec.OperationToken)

	var result GreetOutput
	err := fut.Get(ctx, &result)
	return result, err
}
