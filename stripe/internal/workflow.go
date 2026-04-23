package internal

import (
	"time"

	"go.temporal.io/sdk/workflow"
)

// CallerWorkflow invokes the payment Nexus operation and returns the result.
func CallerWorkflow(ctx workflow.Context, input PaymentInput) (PaymentOutput, error) {
	nexusClient := workflow.NewNexusClient(NexusEndpoint, NexusService)

	fut := nexusClient.ExecuteOperation(ctx, PaymentOp, input, workflow.NexusOperationOptions{
		ScheduleToCloseTimeout: 10 * time.Minute,
	})

	var exec workflow.NexusOperationExecution
	if err := fut.GetNexusOperationExecution().Get(ctx, &exec); err != nil {
		return PaymentOutput{}, err
	}
	workflow.GetLogger(ctx).Info("Nexus operation started", "operationToken", exec.OperationToken)

	var result PaymentOutput
	err := fut.Get(ctx, &result)
	return result, err
}
