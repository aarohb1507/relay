package services

import (
	"log"
	"sync"
	"time"

	"relay/gateway/internal/models"
	"relay/gateway/internal/redis"
	"relay/gateway/internal/repository"
)

const (
	queueReconcileInterval = 5 * time.Second
	maxQueueRetries        = 3
)

type queueRetryTracker struct {
	mu       sync.Mutex
	attempts map[string]int
}

func newQueueRetryTracker() *queueRetryTracker {
	return &queueRetryTracker{attempts: make(map[string]int)}
}

func (tracker *queueRetryTracker) recordFailure(key string) bool {
	tracker.mu.Lock()
	defer tracker.mu.Unlock()

	if tracker.attempts[key] >= maxQueueRetries {
		return false
	}
	tracker.attempts[key]++
	return true
}

func (tracker *queueRetryTracker) reset(key string) {
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	delete(tracker.attempts, key)
}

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
	retries := newQueueRetryTracker()

	go func() {
		ticker := time.NewTicker(queueReconcileInterval)
		defer ticker.Stop()

		for range ticker.C {
			workflows, err := repository.ListPendingQueueWorkflows()
			if err != nil {
				log.Printf("queue reconciler failed to list workflows: %v", err)
				continue
			}

			for _, workflow := range workflows {
				if !retries.recordFailure(workflow.IdempotencyKey) {
					log.Printf("queue reconciler reached retry limit for workflow %s", workflow.ID)
					continue
				}

				queued, err := redis.HasWorkflowTask(workflow)
				if err != nil {
					log.Printf("queue reconciler could not inspect workflow %s: %v", workflow.ID, err)
					continue
				}
				if !queued {
					if err := redis.PublishWorkflow(workflow); err != nil {
						log.Printf("queue reconciler could not publish workflow %s: %v", workflow.ID, err)
						continue
					}
				}

				if err := repository.MarkWorkflowQueued(workflow.ID, workflow.IdempotencyKey); err != nil {
					log.Printf("queue reconciler could not mark workflow %s queued: %v", workflow.ID, err)
					continue
				}
				retries.reset(workflow.IdempotencyKey)
			}
		}
	}()
}
