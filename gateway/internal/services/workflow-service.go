package services

import (
	"log"
	"time"

	"relay/gateway/internal/models"
	"relay/gateway/internal/redis"
	"relay/gateway/internal/repository"
)

func CreateWorkflow(request models.CreateWorkflowRequest) (models.Workflow, error) {
	workflow, created, err := repository.CreateOrGetWorkflow(request)
	if err != nil {
		return models.Workflow{}, err
	}
	if !created {
		return workflow, nil
	}

	if err := redis.PublishWorkflow(workflow); err != nil {
		log.Printf("workflow %s remains pending queue delivery: %v", workflow.ID, err)
		return workflow, nil
	}
	if err := repository.MarkWorkflowQueued(workflow.ID, workflow.IdempotencyKey); err != nil {
		return models.Workflow{}, err
	}
	workflow.QueueStatus = "QUEUED"
	return workflow, nil
}

func GetWorkflow(id string) (models.Workflow, bool, error) {
	return repository.GetWorkflow(id)
}

func StartQueueReconciler() {
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		for range ticker.C {
			workflows, err := repository.ListPendingQueueWorkflows()
			if err != nil {
				log.Printf("queue reconciler failed to list workflows: %v", err)
				continue
			}

			for _, workflow := range workflows {
				if err := redis.PublishWorkflow(workflow); err != nil {
					log.Printf("queue reconciler could not publish workflow %s: %v", workflow.ID, err)
					continue
				}
				if err := repository.MarkWorkflowQueued(workflow.ID, workflow.IdempotencyKey); err != nil {
					log.Printf("queue reconciler could not mark workflow %s queued: %v", workflow.ID, err)
				}
			}
		}
	}()
}
