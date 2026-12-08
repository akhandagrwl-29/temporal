package faultinjection_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/faultinjection"
	"go.temporal.io/server/common/persistence/mock"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
	"go.uber.org/mock/gomock"
)

type injectorSuite struct {
	parallelsuite.Suite[*injectorSuite]
}

func TestInjectorSuite(t *testing.T) {
	parallelsuite.Run(t, &injectorSuite{})
}

func (s *injectorSuite) TestKey() {
	key := faultinjection.FailpointKey(config.ExecutionStoreName, "GetWorkflowExecution")
	s.Equal("persistence.ExecutionStore.GetWorkflowExecution", key.Name())
	s.Equal("Injects an error before the persistence method ExecutionStore.GetWorkflowExecution runs by default. AfterExecution defers injection until the method succeeds.", key.Description())
}

func getTarget(namespaceID string) config.FaultInjectionTarget {
	return config.FaultInjectionTarget{
		Store:   config.ExecutionStoreName,
		Method:  "GetWorkflowExecution",
		Request: &persistence.GetWorkflowExecutionRequest{NamespaceID: namespaceID},
	}
}

func (s *injectorSuite) TestNilRegistry() {
	s.Nil(faultinjection.NewFailpointInjector(nil))
}

func (s *injectorSuite) TestUnconfiguredRegistry() {
	injector := faultinjection.NewFailpointInjector(failpoint.NewRegistry())
	s.NoError(injector(getTarget("ns-1")))
}

func (s *injectorSuite) TestScopedToNamespaceID() {
	errInjected := errors.New("injected")
	key := faultinjection.FailpointKey(config.ExecutionStoreName, "GetWorkflowExecution")
	matching := getTarget("ns-1")
	otherMethod := matching
	otherMethod.Method = "UpdateWorkflowExecution"
	nilRequest := matching
	nilRequest.Request = (*persistence.GetWorkflowExecutionRequest)(nil)
	for _, tc := range []struct {
		name   string
		target config.FaultInjectionTarget
		want   error
	}{
		{name: "matching namespace", target: matching, want: errInjected},
		{name: "different namespace", target: getTarget("ns-2")},
		{name: "empty namespace", target: getTarget("")},
		{name: "different method", target: otherMethod},
		{name: "nil request", target: nilRequest},
	} {
		s.Run(tc.name, func(s *injectorSuite) {
			registry := failpoint.NewRegistry()
			fp := failpoint.New(key)
			fp.CallWith(func(_ context.Context, request *persistence.GetWorkflowExecutionRequest) error {
				if request == matching.Request {
					return errInjected
				}
				return errors.New("unexpected request")
			})
			registry.Set(fp, failpointscope.NamespaceID.Matches("ns-1"))

			s.ErrorIs(faultinjection.NewFailpointInjector(registry)(tc.target), tc.want)
		})
	}
}

func (s *injectorSuite) TestQueueArgument() {
	const messageID int64 = 42
	errInjected := errors.New("injected")
	registry := failpoint.NewRegistry()
	key := faultinjection.FailpointKey(config.QueueName, "DeleteMessageFromDLQ")
	failpointtest.Inject(s.T(), registry, key).CallWith(func(_ context.Context, id int64) error {
		if id == messageID {
			return errInjected
		}
		return errors.New("unexpected queue message ID")
	})

	ctrl := gomock.NewController(s.T())
	baseFactory := mock.NewMockDataStoreFactory(ctrl)
	baseFactory.EXPECT().NewQueue(persistence.NamespaceReplicationQueueType).Return(mock.NewMockQueue(ctrl), nil)
	factory := faultinjection.NewFaultInjectionDatastoreFactory(nil, baseFactory, faultinjection.NewFailpointInjector(registry))
	queue, err := factory.NewQueue(persistence.NamespaceReplicationQueueType)
	s.NoError(err)
	s.ErrorIs(queue.DeleteMessageFromDLQ(s.Context(), messageID), errInjected)
}

func (s *injectorSuite) TestUnknownTargetIsIgnored() {
	registry := failpoint.NewRegistry()
	injector := faultinjection.NewFailpointInjector(registry)
	key := faultinjection.FailpointKey(config.ExecutionStoreName, "GetWorkflowExecution")
	failpointtest.Inject(s.T(), registry, key, failpointtest.MayNotFire()).Return(errors.New("injected"))

	unknown := getTarget("ns-1")
	unknown.Method = "NoSuchMethod"
	s.NoError(injector(unknown), "a server must not fail on a method that has no key")
}

func (s *injectorSuite) TestUnknownKeyPanics() {
	for _, tc := range []struct {
		name   string
		store  config.DataStoreName
		method string
	}{
		{name: "unknown store", store: "NoSuchStore", method: "GetWorkflowExecution"},
		{name: "unknown method", store: config.ExecutionStoreName, method: "NoSuchMethod"},
	} {
		s.Run(tc.name, func(s *injectorSuite) {
			s.Panics(func() { faultinjection.FailpointKey(tc.store, tc.method) })
		})
	}
}

func (s *injectorSuite) TestRuleErrors() {
	catalog := faultinjection.RuleErrors()
	s.Len(catalog, 6)
	s.ErrorAs(catalog["ShardOwnershipLost"], new(*persistence.ShardOwnershipLostError))
	s.ErrorIs(catalog["DeadlineExceeded"], context.DeadlineExceeded)
	s.ErrorAs(catalog["Timeout"], new(*persistence.TimeoutError))
	s.ErrorAs(catalog["ExecuteAndTimeout"], new(*persistence.TimeoutError))
	s.ErrorAs(catalog["ResourceExhausted"], new(*serviceerror.ResourceExhausted))
	s.ErrorAs(catalog["Unavailable"], new(*serviceerror.Unavailable))
}

func (s *injectorSuite) TestAfterExecutionNil() {
	s.NoError(faultinjection.AfterExecution(nil))
}

func (s *injectorSuite) TestFailpointExecution() {
	timeout := &persistence.TimeoutError{Msg: "injected timeout"}
	afterExecution := faultinjection.AfterExecution(timeout)
	storeErr := errors.New("store failed")
	for _, tc := range []struct {
		name       string
		injected   error
		storeCalls int
		storeErr   error
		wantErr    error
	}{
		{name: "before execution", injected: timeout, wantErr: timeout},
		{name: "after execution", injected: afterExecution, storeCalls: 1, wantErr: timeout},
		{name: "store error wins", injected: afterExecution, storeCalls: 1, storeErr: storeErr, wantErr: storeErr},
		{name: "wrapped marker", injected: fmt.Errorf("injected fault: %w", afterExecution), storeCalls: 1, wantErr: timeout},
	} {
		s.Run(tc.name, func(s *injectorSuite) {
			registry := failpoint.NewRegistry()
			key := faultinjection.FailpointKey(config.ExecutionStoreName, "GetWorkflowExecution")
			failpointtest.Inject(s.T(), registry, key).Call(func(context.Context) error {
				return tc.injected
			})

			ctrl := gomock.NewController(s.T())
			baseFactory := mock.NewMockDataStoreFactory(ctrl)
			baseStore := mock.NewMockExecutionStore(ctrl)
			baseFactory.EXPECT().NewExecutionStore().Return(baseStore, nil)
			request := &persistence.GetWorkflowExecutionRequest{}
			baseStore.EXPECT().GetWorkflowExecution(gomock.Any(), request).Return(nil, tc.storeErr).Times(tc.storeCalls)
			factory := faultinjection.NewFaultInjectionDatastoreFactory(nil, baseFactory, faultinjection.NewFailpointInjector(registry))
			store, err := factory.NewExecutionStore()
			s.NoError(err)

			_, err = store.GetWorkflowExecution(s.Context(), request)
			s.Same(tc.wantErr, err)
		})
	}
}
