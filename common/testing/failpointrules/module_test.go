package failpointrules

import (
	"context"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence/faultinjection"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
)

var testKey = failpoint.NewSwitch("failpointrules.test", "A key of the tests of failpointrules.")
var testDelayKey = failpoint.NewFaultKey("failpointrules.delay", "A fault key of the tests of failpointrules.")

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func rulesValue(seed any, key string, probability any) map[string]any {
	if probability == nil {
		probability = 1
	}
	rule := map[string]any{"key": key, "activationProbability": 1, "probability": probability}
	v := map[string]any{"rules": []any{rule}}
	if seed != nil {
		v["seed"] = seed
	}
	return v
}

func (s *applierSuite) newTestApplier(value any) (*applier, *failpoint.Registry, *dynamicconfig.MemoryClient) {
	registry := failpoint.NewRegistry()
	client := dynamicconfig.NewMemoryClient()
	if value != nil {
		client.OverrideSetting(dynamicconfig.TestingFailpointRules, value)
	}
	// The applier gets a client that can't notify, so the tests apply changes by hand.
	a := newApplier(registry, struct{ dynamicconfig.Client }{client}, log.NewNoopLogger())
	a.traceOut = io.Discard
	s.T().Cleanup(func() { s.NoError(a.stop(context.Background())) })
	return a, registry, client
}

// constrainedClient has only a namespace-constrained value for every setting.
type constrainedClient struct{ value any }

func (c constrainedClient) GetValue(dynamicconfig.Key) []dynamicconfig.ConstrainedValue {
	return []dynamicconfig.ConstrainedValue{{Value: c.value, Constraints: dynamicconfig.Constraints{Namespace: "ns"}}}
}

type applierSuite struct {
	parallelsuite.Suite[*applierSuite]
}

func TestApplierSuite(t *testing.T) {
	parallelsuite.Run(t, &applierSuite{})
}

func (s *applierSuite) TestApplier() {
	s.Run("logs that it watches the setting, and whether the client notifies", func(s *applierSuite) {
		for _, tc := range []struct {
			name      string
			client    dynamicconfig.Client
			notifying bool
		}{
			{name: "a client that notifies", client: dynamicconfig.NewMemoryClient(), notifying: true},
			{name: "a client that does not", client: struct{ dynamicconfig.Client }{dynamicconfig.NewMemoryClient()}},
		} {
			s.Run(tc.name, func(s *applierSuite) {
				logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)
				logs := logger.StartCapture()
				a := newApplier(failpoint.NewRegistry(), tc.client, logger)
				s.NoError(a.start(s.Context()))

				logs.RequireContains(s.T(), testlogger.CapturedLogPattern{
					Level:   testlogger.Info,
					Message: "Watching the failpoint rules setting",
					Tags: map[string]any{
						"key":              dynamicconfig.TestingFailpointRules.Key().String(),
						"notifying-client": tc.notifying,
					},
				})
			})
		}
	})

	s.Run("a rule fires its key", func(s *applierSuite) {
		a, registry, _ := s.newTestApplier(rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))
		s.True(testKey.Trip(registry))
	})

	s.Run("a delay rule waits for a duration from dynamic config", func(s *applierSuite) {
		s.Synctest(func(s *applierSuite) {
			a, registry, _ := s.newTestApplier(map[string]any{"seed": 1, "rules": []any{map[string]any{
				"key": testDelayKey.Name(), "activationProbability": 1, "probability": 1,
				"scope": map[string]any{"namespaceID": "id-1", "remoteCluster": "cluster-b"},
				"delay": map[string]any{"min": "2ms", "max": "5ms"},
			}}})
			s.NoError(a.start(s.Context()))
			start := time.Now()
			s.NoError(testDelayKey.Fail(s.Context(), registry, failpointscope.NamespaceID.Is("id-1"), failpointscope.RemoteCluster.Is("cluster-b")))
			s.GreaterOrEqual(time.Since(start), 2*time.Millisecond)
			s.LessOrEqual(time.Since(start), 5*time.Millisecond)
		})
	})

	s.Run("a rule fires its key only in the configured namespace ID", func(s *applierSuite) {
		a, registry, _ := s.newTestApplier(failpoint.RuleSetSpec{
			Rules: []failpoint.RuleSpec{{
				Key:                   testKey.Name(),
				Scope:                 map[string]string{failpointscope.NamespaceIDName: "id-1"},
				ActivationProbability: new(1.0),
				Probability:           new(1.0),
			}},
		})
		s.NoError(a.start(s.Context()))
		s.True(testKey.Trip(registry, failpointscope.NamespaceScope("id-1")...))
		s.False(testKey.Trip(registry, failpointscope.NamespaceScope("id-2")...))
	})

	s.Run("refuses to start with an invalid value", func(s *applierSuite) {
		a, registry, _ := s.newTestApplier(rulesValue(1, "failpointrules.undeclared", nil))
		s.ErrorContains(a.start(s.Context()), dynamicconfig.TestingFailpointRules.Key().String())
		s.False(testKey.Trip(registry))
	})

	s.Run("resolves a known error", func(s *applierSuite) {
		key := faultinjection.FailpointKey(config.ExecutionStoreName, "CreateWorkflowExecution")
		a, registry, _ := s.newTestApplier(map[string]any{"rules": []any{map[string]any{
			"key": key.Name(), "activationProbability": 1, "errors": map[string]any{"Unavailable": 1},
		}}})
		s.NoError(a.start(s.Context()))
		var unavailable *serviceerror.Unavailable
		s.ErrorAs(key.Fail(s.Context(), registry), &unavailable)
	})

	s.Run("rejects an unknown error", func(s *applierSuite) {
		key := faultinjection.FailpointKey(config.ExecutionStoreName, "CreateWorkflowExecution")
		a, registry, _ := s.newTestApplier(map[string]any{"rules": []any{map[string]any{
			"key": key.Name(), "activationProbability": 1, "errors": map[string]any{"UnknownError": 1},
		}}})
		s.ErrorContains(a.start(s.Context()), `unknown error "UnknownError"`)
		s.NoError(key.Fail(s.Context(), registry))
	})

	s.Run("keeps the previous rules after an invalid update", func(s *applierSuite) {
		a, registry, client := s.newTestApplier(rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(1, testKey.Name(), 2))
		s.Error(a.watcher.Update())
		s.True(testKey.Trip(registry))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(1, testKey.Name(), 0))
		s.NoError(a.watcher.Update())
		s.False(testKey.Trip(registry))
	})

	s.Run("refuses a setting that has only constrained values", func(s *applierSuite) {
		registry := failpoint.NewRegistry()
		a := newApplier(registry, constrainedClient{value: rulesValue(1, testKey.Name(), nil)}, log.NewNoopLogger())
		s.ErrorContains(a.start(s.Context()), "takes no constraints")
		s.False(testKey.Trip(registry))
	})

	s.Run("keeps the previous rules when an update has only constrained values", func(s *applierSuite) {
		a, registry, _ := s.newTestApplier(rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))

		a.watcher.client = constrainedClient{value: rulesValue(1, testKey.Name(), 0)}
		s.ErrorContains(a.watcher.Update(), "takes no constraints")
		s.True(testKey.Trip(registry))
	})

	s.Run("picks one seed for a setting without one", func(s *applierSuite) {
		a, _, client := s.newTestApplier(rulesValue(nil, testKey.Name(), 0.5))
		s.NoError(a.start(s.Context()))
		seed := a.seed

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(nil, "failpointrules.*", 0.5))
		s.NoError(a.watcher.Update())
		s.Equal(seed, a.seed, "a change of the rules keeps the seed")

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(7, testKey.Name(), 0.5))
		s.NoError(a.watcher.Update())
		s.EqualValues(7, a.seed, "a seed of the setting wins")
	})

	s.Run("an absent setting leaves the rules of the registry", func(s *applierSuite) {
		a, registry, _ := s.newTestApplier(nil)
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{{Key: failpoint.KeyPattern(testKey.Name()), ActivationProbability: 1, Probability: 1}}}))
		s.NoError(a.start(s.Context()))
		s.True(testKey.Trip(registry))
		s.NoError(a.stop(s.Context()))
		s.True(testKey.Trip(registry))
	})

	s.Run("removing the setting removes the rules that it applied", func(s *applierSuite) {
		a, registry, client := s.newTestApplier(rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))
		s.True(testKey.Trip(registry))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, nil)
		s.NoError(a.watcher.Update())
		s.False(testKey.Trip(registry))
	})

	s.Run("stop leaves rules that someone else set after the applier", func(s *applierSuite) {
		a, registry, _ := s.newTestApplier(rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))
		other := failpoint.Rule{Key: failpoint.KeyPattern(testKey.Name()), ActivationProbability: 1, Probability: 1}
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 2, Rules: []failpoint.Rule{other}}))
		s.NoError(a.stop(s.Context()))
		s.True(testKey.Trip(registry))
	})

	for _, tc := range []struct {
		name    string
		initial bool
	}{
		{name: "at startup", initial: true},
		{name: "after a config update"},
	} {
		s.Run("traces rules "+tc.name, func(s *applierSuite) {
			value := rulesValue(1, testKey.Name(), nil)
			var initial any
			if tc.initial {
				initial = value
			}
			a, registry, client := s.newTestApplier(initial)
			var out strings.Builder
			a.traceOut = &out
			s.NoError(a.start(s.Context()))
			if !tc.initial {
				client.OverrideSetting(dynamicconfig.TestingFailpointRules, value)
				s.NoError(a.watcher.Update())
			}
			s.True(testKey.Trip(registry))
			s.NoError(a.stop(s.Context()))

			s.Equal(`CHAOS event=activation key="failpointrules.test" rule="failpointrules.test" active=true
CHAOS event=fire key="failpointrules.test" scope="" execution=1 action=On rule="failpointrules.test"
`, out.String())
		})
	}

	s.Run("stop does not wait for a trace that cannot be written", func(s *applierSuite) {
		s.Synctest(func(s *applierSuite) {
			a, registry, _ := s.newTestApplier(rulesValue(1, testKey.Name(), nil))
			release := make(chan struct{})
			defer close(release)
			a.traceOut = writerFunc(func(p []byte) (int, error) {
				<-release
				return len(p), nil
			})
			s.NoError(a.start(s.Context()))
			s.True(testKey.Trip(registry))
			synctest.Wait()

			start := time.Now()
			s.NoError(a.stop(context.Background()))
			s.Equal(5*time.Second, time.Since(start))
		})
	})

	s.Run("does not trace without rules", func(s *applierSuite) {
		a, registry, _ := s.newTestApplier(nil)
		var out strings.Builder
		a.traceOut = &out
		s.NoError(a.start(s.Context()))
		registry.Set(failpoint.New(testKey).On(), failpoint.AnyScope)
		s.True(testKey.Trip(registry))
		s.NoError(a.stop(s.Context()))
		s.Empty(out.String())
	})

	s.Run("stop removes the rules and ignores later updates", func(s *applierSuite) {
		a, registry, client := s.newTestApplier(rulesValue(1, testKey.Name(), nil))
		s.NoError(a.start(s.Context()))
		s.NoError(a.stop(s.Context()))
		s.False(testKey.Trip(registry))

		client.OverrideSetting(dynamicconfig.TestingFailpointRules, rulesValue(1, testKey.Name(), 1))
		s.NoError(a.watcher.Update())
		s.False(testKey.Trip(registry))
	})
}

func (s *applierSuite) TestApplyPreservesErrorRuleSequence() {
	key := faultinjection.FailpointKey(config.ExecutionStoreName, "CreateWorkflowExecution")
	spec := failpoint.RuleSetSpec{
		Seed: new(uint64(42)),
		Rules: []failpoint.RuleSpec{{
			Key:                   key.Name(),
			ActivationProbability: new(1.0),
			Errors:                map[string]*float64{"ExecuteAndTimeout": new(0.5)},
		}},
	}
	a, registry, client := s.newTestApplier(spec)
	reference, referenceRegistry, _ := s.newTestApplier(spec)
	s.NoError(a.start(s.Context()))
	s.NoError(reference.start(s.Context()))

	compare := func() {
		for range 16 {
			s.Equal(key.Fail(s.Context(), referenceRegistry), key.Fail(s.Context(), registry))
		}
	}
	compare()
	s.NoError(a.watcher.Update())
	compare()

	spec.Rules = append(spec.Rules, failpoint.RuleSpec{
		Key: testKey.Name(), ActivationProbability: new(1.0), Probability: new(1.0),
	})
	client.OverrideSetting(dynamicconfig.TestingFailpointRules, spec)
	s.NoError(a.watcher.Update())
	s.True(testKey.Trip(registry))
	compare()
}

func (s *applierSuite) TestModuleWithoutRegistry() {
	client := dynamicconfig.NewMemoryClient()
	client.OverrideSetting(dynamicconfig.TestingFailpointRules, map[string]any{"unknown": true})
	var registry *failpoint.Registry

	app := fxtest.New(s.T(),
		fx.Supply(
			registry,
			fx.Annotate(client, fx.As(new(dynamicconfig.Client))),
			fx.Annotate(log.NewNoopLogger(), fx.As(new(log.Logger))),
		),
		Module,
	)
	// Without failpoints the setting is not even read, so an invalid value is ignored.
	app.RequireStart()
	app.RequireStop()
}
