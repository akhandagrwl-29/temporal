package workflow

import (
	"context"
	"encoding/base64"
	"errors"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	workerservicepb "go.temporal.io/api/nexusservices/workerservice/v1"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/workercommands"
	historyi "go.temporal.io/server/service/history/interfaces"
	"google.golang.org/protobuf/proto"
)

// WorkflowHeartbeatNotificationUpdateAdmittedMetricTag is a dummy event type: admitting an Update writes no history
// event (WorkflowExecutionUpdateAdmitted is only written when reapplying on reset).
const WorkflowHeartbeatNotificationUpdateAdmittedMetricTag = "UpdateAdmitted"

// IsWorkflowHeartbeatNotificationEnabled checks whether the rollout includes the workflow.
func IsWorkflowHeartbeatNotificationEnabled(
	shardCtx historyi.ShardContext, namespaceName, workflowID string) bool {
	config := shardCtx.GetConfig()
	rolloutPercent := config.WorkflowHeartbeatNotificationRolloutPercent(namespaceName)
	return dynamicconfig.RolloutAccepts(
		[]byte(namespaceName+"\x00"+workflowID),
		rolloutPercent,
	)
}

// IsWorkflowHeartbeatNotificationInputType reports whether an event type is eligible for a Workflow Task heartbeat notification.
// An event type that is never buffered does not need WHN. Buffering alone does not make an event eligible;
// for example, ActivityTaskStarted records progress but does not normally require a new Workflow Task.
func IsWorkflowHeartbeatNotificationInputType(eventType enumspb.EventType) bool {
	switch eventType {
	case
		// signal
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
		enumspb.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED,
		enumspb.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
		// cancel
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
		enumspb.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
		enumspb.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
		// timer
		enumspb.EVENT_TYPE_TIMER_FIRED,
		// child workflow
		enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED,
		enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED,
		enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT,
		enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED,
		enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED,
		enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
		enumspb.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED,
		// nexus operation
		enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
		enumspb.EVENT_TYPE_NEXUS_OPERATION_FAILED,
		enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT,
		enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCELED,
		enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED,
		enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED,
		enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED,
		// todo: activity results may need a different handling mechanism for potential high unnecessary traffic it may trigger
		enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
		enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
		return true
	default:
		return false
	}
}

// HasBufferedWorkflowHeartbeatNotificationInput reports whether a prior WHN-eligible event is buffered.
// Events in newBufferedEvents are excluded by pointer identity.
func HasBufferedWorkflowHeartbeatNotificationInput(ms historyi.MutableState, newBufferedEvents []*historypb.HistoryEvent) bool {
	newEventSet := make(map[*historypb.HistoryEvent]struct{}, len(newBufferedEvents))
	for _, event := range newBufferedEvents {
		newEventSet[event] = struct{}{}
	}
	return ms.HasAnyBufferedEvent(func(event *historypb.HistoryEvent) bool {
		if _, ok := newEventSet[event]; ok {
			return false
		}
		return IsWorkflowHeartbeatNotificationInputType(event.GetEventType())
	})
}

// handleWorkflowHeartbeatNotification handles buffered events waiting for the next Workflow Task to reach the worker.
// Admitted Updates can also trigger WHN while waiting for that task, through the Update path.
func (c *ContextImpl) handleWorkflowHeartbeatNotification(
	ctx context.Context,
	shardCtx historyi.ShardContext,
	newBufferedEvents []*historypb.HistoryEvent,
) {
	if len(newBufferedEvents) == 0 || !c.MutableState.HasStartedWorkflowTask() {
		return
	}

	filteredNewBufferedEventTypes := make([]string, 0, len(newBufferedEvents))
	for _, event := range newBufferedEvents {
		if IsWorkflowHeartbeatNotificationInputType(event.GetEventType()) {
			filteredNewBufferedEventTypes = append(filteredNewBufferedEventTypes, event.GetEventType().String())
		}
	}
	if len(filteredNewBufferedEventTypes) == 0 {
		return
	}

	hadBufferedInput := HasBufferedWorkflowHeartbeatNotificationInput(c.MutableState, newBufferedEvents)
	firstBufferedInput := !hadBufferedInput && !c.hasPendingUpdateForWorkflowHeartbeatNotification()
	namespaceEntry := c.MutableState.GetNamespaceEntry()
	if namespaceEntry == nil {
		return
	}
	namespaceName := namespaceEntry.Name().String()
	handler := c.metricsHandler.WithTags(metrics.NamespaceTag(namespaceName))

	// The rollout setting controls WHN dispatch, while these metrics count all eligible buffered inputs.
	for i, eventType := range filteredNewBufferedEventTypes {
		inputHandler := handler.WithTags(metrics.EventTypeTag(eventType))
		metrics.WorkflowHeartbeatNotificationBufferedInput.With(inputHandler).Record(1)
		if firstBufferedInput && i == 0 {
			metrics.WorkflowHeartbeatNotificationEstimatedFirstBufferedInput.With(inputHandler).Record(1)
		}
	}
	if !firstBufferedInput || !IsWorkflowHeartbeatNotificationEnabled(shardCtx, namespaceName, c.workflowKey.WorkflowID) {
		return
	}
	triggerEventType := filteredNewBufferedEventTypes[0]
	notification, err := BuildWorkflowHeartbeatNotification(c.MutableState, triggerEventType)
	if err != nil {
		metrics.WorkflowHeartbeatNotificationResults.With(handler).Record(1,
			metrics.EventTypeTag(triggerEventType),
			metrics.WorkflowHeartbeatNotificationUnableToBuildTag(),
		)
		c.logger.Warn("WHN: Unable to prepare workflow heartbeat notification", tag.Error(err))
		return
	}
	if notification == nil {
		metrics.WorkflowHeartbeatNotificationResults.With(handler).Record(1,
			metrics.EventTypeTag(triggerEventType),
			metrics.WorkflowHeartbeatNotificationNotSupportedTag(),
		)
		return
	}
	SendWorkflowHeartbeatNotification(ctx, shardCtx, notification)
}

type WorkflowHeartbeatNotification struct {
	workflowKey      definition.WorkflowKey
	namespaceName    string
	controlQueue     string
	taskToken        []byte
	triggerEventType string
}

// BuildWorkflowHeartbeatNotification snapshots the started task while the workflow lease is held.
// It returns a nil notification and nil error when the worker has no control queue and does not support WHN.
func BuildWorkflowHeartbeatNotification(ms historyi.MutableState, triggerEventType string) (*WorkflowHeartbeatNotification, error) {
	if triggerEventType == "" {
		return nil, errors.New("workflow heartbeat notification has no trigger event type")
	}
	info := ms.GetExecutionInfo()
	if info == nil {
		return nil, errors.New("workflow execution info is missing")
	}
	controlQueue := info.GetWorkflowTaskWorkerControlQueue()
	if controlQueue == "" {
		return nil, nil
	}
	key := ms.GetWorkflowKey()
	taskToken, err := RebuildCurrentWorkflowTaskToken(key, info)
	if err != nil {
		return nil, err
	}
	namespaceEntry := ms.GetNamespaceEntry()
	if namespaceEntry == nil || namespaceEntry.Name() == "" {
		return nil, errors.New("workflow heartbeat notification has no namespace name")
	}
	token, err := tasktoken.NewSerializer().Serialize(taskToken)
	if err != nil {
		return nil, err
	}
	return &WorkflowHeartbeatNotification{
		workflowKey:      key,
		namespaceName:    namespaceEntry.Name().String(),
		controlQueue:     controlQueue,
		taskToken:        token,
		triggerEventType: triggerEventType,
	}, nil
}

// RebuildCurrentWorkflowTaskToken rebuilds the task token given to the worker for the started workflow task.
func RebuildCurrentWorkflowTaskToken(key definition.WorkflowKey, info *persistencespb.WorkflowExecutionInfo) (*tokenspb.Task, error) {
	switch {
	case info.GetWorkflowTaskStartedEventId() == common.EmptyEventID:
		return nil, errors.New("workflow task has not started")
	case info.GetWorkflowTaskStartedClock() == nil:
		return nil, errors.New("workflow task started clock is missing")
	case key.NamespaceID == "" || key.WorkflowID == "" || key.RunID == "":
		return nil, errors.New("workflow task token requires a namespace ID, workflow ID, and run ID")
	case info.GetWorkflowTaskScheduledEventId() == common.EmptyEventID:
		return nil, errors.New("workflow task scheduled event ID is missing")
	case info.GetWorkflowTaskStartedTime() == nil:
		return nil, errors.New("workflow task started time is missing")
	case info.GetWorkflowTaskAttempt() <= 0:
		return nil, errors.New("workflow task attempt is missing")
	}
	return tasktoken.NewWorkflowTaskToken(
		key.NamespaceID,
		key.WorkflowID,
		key.RunID,
		info.GetWorkflowTaskScheduledEventId(),
		info.GetWorkflowTaskStartedEventId(),
		common.CloneProto(info.GetWorkflowTaskStartedTime()),
		info.GetWorkflowTaskAttempt(),
		common.CloneProto(info.GetWorkflowTaskStartedClock()),
		info.GetWorkflowTaskVersion(),
	), nil
}

// SendWorkflowHeartbeatNotification is called after the input transaction succeeds and returns without blocking.
// A background goroutine dispatches the notification to the worker's control queue through Matching and waits
// asynchronously for the worker's response, up to WorkflowHeartbeatNotificationDispatchTimeout.
// Delivery is best effort. Dispatch outcomes are recorded in metrics.
func SendWorkflowHeartbeatNotification(
	ctx context.Context,
	shardCtx historyi.ShardContext,
	notification *WorkflowHeartbeatNotification,
) {
	if notification == nil || !IsWorkflowHeartbeatNotificationEnabled(shardCtx, notification.namespaceName, notification.workflowKey.WorkflowID) {
		return
	}
	// TODO(experimental@whn): consider a bounded queue instead of a goroutine per notification, to cap
	// concurrency and drop notifications when full. Options:
	//   - The history in-memory task queue. It currently only supports timed history tasks (CategoryMemoryTimer),
	//     so it would first need to support immediate tasks. Its timer fires at the task's exact visibility time,
	//     but when all scheduler workers are busy it pushes the task back by 1s (workerBusyRescheduleDelay), which
	//     is longer than WorkflowHeartbeatNotificationDispatchTimeout (500ms default). Check it is fast enough.
	//   - A dedicated ctasks.FIFOScheduler with its own worker pool, where TrySubmit drops when the queue is full.
	go func() {
		logger := log.With(shardCtx.GetLogger(),
			tag.WorkflowNamespace(notification.namespaceName),
			tag.WorkflowID(notification.workflowKey.WorkflowID),
			tag.WorkflowRunID(notification.workflowKey.RunID),
		)
		var panicErr error
		defer log.CapturePanic(logger, &panicErr)

		handler := shardCtx.GetMetricsHandler().WithTags(
			metrics.NamespaceTag(notification.namespaceName),
			metrics.EventTypeTag(notification.triggerEventType),
		)
		matchingClient, err := shardCtx.GetMatchingClient()
		if err != nil {
			metrics.WorkflowHeartbeatNotificationResults.With(handler).Record(1, metrics.StringTag("result", "internal_error"))
			logger.Error("WHN: Unable to get Matching client for workflow heartbeat notification", tag.Error(err))
			return
		}
		command := &workerpb.WorkerCommand{Type: &workerpb.WorkerCommand_WorkflowHeartbeatNotification{
			WorkflowHeartbeatNotification: &workerpb.WorkflowHeartbeatNotificationCommand{
				TaskToken: notification.taskToken,
				Execution: &commonpb.WorkflowExecution{
					WorkflowId: notification.workflowKey.WorkflowID,
					RunId:      notification.workflowKey.RunID,
				},
			},
		}}
		request, err := workercommands.NewDispatchRequest(notification.workflowKey.NamespaceID, notification.controlQueue, []*workerpb.WorkerCommand{command})
		if err != nil {
			metrics.WorkflowHeartbeatNotificationResults.With(handler).Record(1, metrics.StringTag("result", "internal_error"))
			logger.Error("WHN: Unable to encode workflow heartbeat notification", tag.Error(err))
			return
		}
		// TODO(experimental@whn): relax WorkflowHeartbeatNotificationDispatchTimeout once Matching keeps a shorter
		// buffer than the 1s Nexus MinDispatchTaskTimeout for WHN commands.
		dispatchCtx, dispatchCancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			shardCtx.GetConfig().WorkflowHeartbeatNotificationDispatchTimeout(notification.namespaceName),
		)
		defer dispatchCancel()
		dispatchStart := time.Now()
		resp, err := matchingClient.DispatchNexusTask(dispatchCtx, request)
		recordWorkflowHeartbeatNotificationResult(handler, logger, notification, resp, err, time.Since(dispatchStart))
	}()
}

func recordWorkflowHeartbeatNotificationResult(
	handler metrics.Handler,
	logger log.Logger,
	notification *WorkflowHeartbeatNotification,
	resp *matchingservice.DispatchNexusTaskResponse,
	err error,
	latency time.Duration,
) {
	metrics.WorkflowHeartbeatNotificationDeliveryLatency.With(handler).Record(latency)
	results := metrics.WorkflowHeartbeatNotificationResults.With(handler)
	const (
		dispatchTimeoutResult = "dispatch_timeout"
		invalidResponseResult = "invalid_response"
	)

	// Handle the Matching RPC's deadline or other RPC error before inspecting the response.
	if err != nil {
		resultTag := "dispatch_error"
		if common.IsContextDeadlineExceededErr(err) {
			resultTag = dispatchTimeoutResult
		}
		results.Record(1, metrics.StringTag("result", resultTag))
		logger.Warn("WHN: Unable to dispatch workflow heartbeat notification", tag.Error(err))
		return
	}

	// Classify the outer Nexus response, which can report a Matching timeout or a worker failure.
	dispatchResult := commonnexus.ClassifyStartOperationDispatch(resp)
	if !dispatchResult.Outcome.Succeeded() {
		// Matching can time out waiting for a worker to take the notification or return a response.
		if dispatchResult.Outcome == commonnexus.DispatchOutcomeRequestTimeout {
			results.Record(1, metrics.StringTag("result", dispatchTimeoutResult))
			logger.Warn("WHN: Timed out waiting for a worker to receive or respond to workflow heartbeat notification")
			return
		}
		results.Record(1, metrics.StringTag("result", dispatchResult.OutcomeTag().Value))
		if workerErr := commonnexus.DispatchResultToError(dispatchResult); workerErr != nil {
			logger.Error("WHN: Worker failed workflow heartbeat notification", tag.Error(workerErr))
		} else {
			logger.Error("WHN: Unexpected Nexus response for workflow heartbeat notification",
				tag.NewStringTag("outcome", string(dispatchResult.Outcome)),
			)
		}
		return
	}

	// Decode the WHN result after Nexus accepts the command. Some successful outcomes carry no payload.
	whnResult, decodeErr := decodeWorkflowHeartbeatNotificationResult(dispatchResult.OperationResult)
	if decodeErr != nil {
		results.Record(1, metrics.StringTag("result", invalidResponseResult))
		logger.Warn("WHN: Unable to decode workflow heartbeat notification result", tag.Error(decodeErr))
		return
	}
	if whnResult == nil {
		resultTag := dispatchResult.OutcomeTag().Value
		if dispatchResult.Outcome == commonnexus.DispatchOutcomeSyncSuccess {
			resultTag = invalidResponseResult
		}
		results.Record(1, metrics.StringTag("result", resultTag))
		logger.Warn("WHN: Nexus response did not include a workflow heartbeat notification result",
			tag.NewStringTag("outcome", string(dispatchResult.Outcome)),
		)
		return
	}
	outcome := whnResult.GetOutcome()
	results.Record(1, metrics.StringTag("result", workerpb.WorkflowHeartbeatNotificationResult_Outcome_name[int32(outcome)]))
	if outcome == workerpb.WorkflowHeartbeatNotificationResult_OUTCOME_TASK_TOKEN_MISMATCH {
		logger.Info("WHN: Workflow heartbeat notification task token mismatch",
			tag.NewStringTag("notification_task_token", base64.StdEncoding.EncodeToString(notification.taskToken)),
			tag.NewStringTag("current_task_token", base64.StdEncoding.EncodeToString(whnResult.GetCurrentTaskToken())),
		)
	}
}

// decodeWorkflowHeartbeatNotificationResult returns a nil result for an empty payload.
func decodeWorkflowHeartbeatNotificationResult(payload *commonpb.Payload) (*workerpb.WorkflowHeartbeatNotificationResult, error) {
	data := payload.GetData()
	if len(data) == 0 {
		return nil, nil
	}
	var commandResponse workerservicepb.ExecuteCommandsResponse
	if err := proto.Unmarshal(data, &commandResponse); err != nil {
		return nil, err
	}
	if len(commandResponse.GetResults()) != 1 {
		return nil, errors.New("worker commands response must contain exactly one result")
	}
	result := commandResponse.GetResults()[0].GetWorkflowHeartbeatNotification()
	if result == nil {
		return nil, errors.New("worker commands response does not contain a workflow heartbeat notification result")
	}
	if _, ok := workerpb.WorkflowHeartbeatNotificationResult_Outcome_name[int32(result.GetOutcome())]; !ok {
		return nil, errors.New("workflow heartbeat notification result has an unknown outcome")
	}
	return result, nil
}

// hasPendingUpdateForWorkflowHeartbeatNotification checks for unsent Updates in the existing, current-version Registry.
// It reads c.updateRegistry directly; calling c.UpdateRegistry could clear or create a Registry.
func (c *ContextImpl) hasPendingUpdateForWorkflowHeartbeatNotification() bool {
	return c.updateRegistry != nil &&
		c.updateRegistry.FailoverVersion() == c.MutableState.GetCurrentVersion() &&
		c.updateRegistry.HasOutgoingMessages(false)
}
