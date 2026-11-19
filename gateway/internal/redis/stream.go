package redis

import (
	"fmt"

	goredis "github.com/redis/go-redis/v9"

	"relay/gateway/internal/models"
)

const WorkflowStream = "agent_tasks"

func PublishWorkflow(workflow models.Workflow) error {
	_, err := Client.XAdd(Ctx, &goredis.XAddArgs{
		Stream: WorkflowStream,
		Values: map[string]interface{}{
			"workflow_id": workflow.ID,
			"task_key":    workflow.IdempotencyKey,
		},
	}).Result()
	return err
}

func HasWorkflowTask(workflow models.Workflow) (bool, error) {
	messages, err := Client.XRange(Ctx, WorkflowStream, "-", "+").Result()
	if err != nil {
		return false, fmt.Errorf("scan workflow stream: %w", err)
	}

	for _, message := range messages {
		if fmt.Sprint(message.Values["workflow_id"]) != workflow.ID {
			continue
		}
		if fmt.Sprint(message.Values["task_key"]) == workflow.IdempotencyKey {
			return true, nil
		}
	}
	return false, nil
}
