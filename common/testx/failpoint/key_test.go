package failpoint_test

import (
	"cmp"
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type keySuite struct {
	parallelsuite.Suite[*keySuite]
}

func TestKeySuite(t *testing.T) {
	parallelsuite.Run(t, &keySuite{})
}

func (s *keySuite) TestSwitch() {
	s.Run("accessors", func(s *keySuite) {
		s.Equal([3]string{"test.switch", "test.switch", "test key"},
			[3]string{testSwitch.Name(), testSwitch.String(), testSwitch.Description()})
		s.Empty(failpoint.UndeclaredSwitch("test.undeclared").Description())
	})
	for _, tc := range []struct {
		name, key, description string
	}{
		{name: "duplicate name", key: "test.switch", description: "test key"},
		{name: "empty name", description: "test key"},
		{name: "wildcard in the name", key: "test.*", description: "test key"},
		{name: "empty description", key: "test.undescribed"},
	} {
		s.Run(tc.name+" panics", func(s *keySuite) {
			s.Panics(func() { failpoint.NewSwitch(tc.key, tc.description) })
		})
	}
}

func (s *keySuite) TestKeys() {
	hook := failpoint.NewHookKey[string]("test.hook")
	keys := failpoint.Keys()
	s.True(slices.IsSortedFunc(keys, func(a, b failpoint.KeyInfo) int { return cmp.Compare(a.Name, b.Name) }))
	s.False(slices.ContainsFunc(keys, func(key failpoint.KeyInfo) bool { return key.Name == hook.Name() }))
	for _, want := range []failpoint.KeyInfo{
		{Name: "test.switch", Description: "test key", Class: failpoint.KeyClassChaos, Kind: failpoint.KeyKindSwitch, Switch: testSwitch},
		{Name: "test.only", Description: "test key", Class: failpoint.KeyClassNoChaos, Kind: failpoint.KeyKindSwitch, Switch: noChaosSwitch},
		{Name: "test.fault", Description: "test fault key", Class: failpoint.KeyClassChaos, Kind: failpoint.KeyKindFault, Fault: testFault},
		{Name: "errrule.nochaos", Description: "A NoChaos fault key for rule tests.", Class: failpoint.KeyClassNoChaos, Kind: failpoint.KeyKindFault, Fault: noChaosFault},
	} {
		s.Run(want.Name, func(s *keySuite) {
			s.Contains(keys, want)
		})
	}
}

func (s *keySuite) TestFaultKey() {
	s.Run("accessors", func(s *keySuite) {
		s.Equal([3]string{"test.fault", "test.fault", "test fault key"},
			[3]string{testFault.Name(), testFault.String(), testFault.Description()})
		s.Empty(failpoint.FaultKey{}.Description())
	})
	for _, tc := range []struct {
		name, key, description string
	}{
		{name: "duplicate switch name", key: "test.switch", description: "test key"},
		{name: "duplicate fault name", key: "test.fault", description: "test key"},
		{name: "empty name", description: "test key"},
		{name: "wildcard in the name", key: "test.*", description: "test key"},
		{name: "empty description", key: "test.undescribed.fault"},
	} {
		s.Run(tc.name+" panics", func(s *keySuite) {
			s.Panics(func() { failpoint.NewFaultKey(tc.key, tc.description) })
		})
	}
}

func (s *keySuite) TestHookKey() {
	key := failpoint.NewHookKey[string]("test.hook")
	s.Equal("test.hook", key.Name())
	s.Equal("test.hook", key.String())

	registry := failpoint.NewRegistry()
	s.ErrorContains(registry.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{
		{Key: "test.hook", ActivationProbability: 1, Probability: 1},
	}}), `key "test.hook" is not declared`)
	s.NoError(registry.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{
		{Key: "test.*", ActivationProbability: 1, Probability: 1},
	}}))
	value, ok := key.Execute(registry)
	s.Empty(value)
	s.False(ok)
}

func (s *keySuite) TestFaultRuleDelayCancellation() {
	s.Synctest(func(s *keySuite) {
		registry := failpoint.NewRegistry()
		s.NoError(registry.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{{
			Key: failpoint.KeyPattern(testFault.Name()), ActivationProbability: 1, Probability: 1,
			Delay: &failpoint.DelayRange{Min: time.Hour, Max: time.Hour},
		}}}))
		ctx, cancel := context.WithCancel(s.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- testFault.FailWith(ctx, registry, nil) }()
		synctest.Wait()
		s.Empty(done)

		cancel()
		synctest.Wait()
		s.Len(done, 1)
		s.ErrorIs(s.Rcv(done), context.Canceled)
	})
}
