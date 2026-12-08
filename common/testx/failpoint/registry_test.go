package failpoint_test

import (
	"errors"
	"slices"
	"sync"
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type registrySuite struct {
	parallelsuite.Suite[*registrySuite]
}

func TestRegistrySuite(t *testing.T) {
	parallelsuite.Run(t, &registrySuite{})
}

func (s *registrySuite) TestSetGetDelete() {
	matcher := tenant.Matches("acme")
	s.Run("sets, gets, replaces, and deletes registrations", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		s.Nil(registry.Get(testSwitch, failpoint.AnyScope))

		fp1 := failpoint.New(testSwitch)
		fp2 := failpoint.New(testSwitch).On()
		registry.Set(fp1, failpoint.AnyScope)
		registry.Set(fp2, matcher)
		s.Same(fp1, registry.Get(testSwitch, failpoint.AnyScope))
		s.Same(fp2, registry.Get(testSwitch, matcher))
		s.Nil(registry.Get(testSwitch, tenant.Matches("globex")))

		fp3 := failpoint.New(testSwitch).On()
		registry.Set(fp3, matcher)
		s.Same(fp3, registry.Get(testSwitch, matcher), "the same matcher replaces the registration")
		s.False(fp2.IsOn())

		registry.Delete(testSwitch, matcher)
		s.Nil(registry.Get(testSwitch, matcher))
		s.False(fp3.IsOn())
		s.Same(fp1, registry.Get(testSwitch, failpoint.AnyScope))

		registry.Delete(testSwitch, failpoint.AnyScope)
		s.Nil(registry.Get(testSwitch, failpoint.AnyScope))
	})

	s.Run("removes and disables its registration once", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(testSwitch).On()
		remove := registry.Set(fp, matcher)

		remove()
		s.Nil(registry.Get(testSwitch, matcher))
		s.False(fp.IsOn())

		registry.Set(fp.On(), matcher)
		remove()
		s.Same(fp, registry.Get(testSwitch, matcher))
		s.True(testSwitch.Trip(registry, tenant.Is("acme")))
	})

	s.Run("keeps a replacement registered and enabled", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		remove := registry.Set(failpoint.New(testSwitch), matcher)
		replacement := failpoint.New(testSwitch).On()
		registry.Set(replacement, matcher)

		remove()
		s.Same(replacement, registry.Get(testSwitch, matcher))
		s.True(testSwitch.Trip(registry, tenant.Is("acme")))
	})

	s.Run("registering the same failpoint twice keeps the first cleanup valid", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(testSwitch).On()
		remove := registry.Set(fp, matcher)
		registry.Set(fp, matcher)
		s.True(testSwitch.Trip(registry, tenant.Is("acme")))

		remove()
		s.Nil(registry.Get(testSwitch, matcher))
	})

	s.Run("removes only its matcher for a shared failpoint", func(s *registrySuite) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(testSwitch)
		removeScoped := registry.Set(fp, matcher)
		removeUnscoped := registry.Set(fp, failpoint.AnyScope)

		removeScoped()
		s.Nil(registry.Get(testSwitch, matcher))
		s.Same(fp, registry.Get(testSwitch, failpoint.AnyScope))
		removeUnscoped()
		s.Nil(registry.Get(testSwitch, failpoint.AnyScope))
	})
}

func (s *registrySuite) TestLookupSpecificity() {
	for _, tc := range []struct {
		name      string
		matchers  [2]failpoint.Matcher
		wantFires [2]int64
	}{
		{
			name:      "a scoped match beats an earlier unscoped registration",
			matchers:  [2]failpoint.Matcher{failpoint.AnyScope, tenant.Matches("acme")},
			wantFires: [2]int64{0, 1},
		},
		{
			name:      "the first scoped match wins a tie",
			matchers:  [2]failpoint.Matcher{region.Matches("eu"), tenant.Matches("acme")},
			wantFires: [2]int64{1, 0},
		},
	} {
		s.Run(tc.name, func(s *registrySuite) {
			registry := failpoint.NewRegistry()
			first := failpoint.New(testSwitch).On()
			second := failpoint.New(testSwitch).On()
			registry.Set(first, tc.matchers[0])
			registry.Set(second, tc.matchers[1])

			s.True(testSwitch.Trip(registry, tenant.Is("acme"), region.Is("eu")))
			fires := [2]int64{first.TotalFires(), second.TotalFires()}
			s.Equal(tc.wantFires, fires)
		})
	}
}

// A switch, a fault key and a hook key can have the same name. Each one only sees its own
// registration.
func (s *registrySuite) TestKindsWithSameNameAreIndependent() {
	registry := failpoint.NewRegistry()
	name := testFault.Name()
	switchKey := failpoint.UndeclaredSwitch(name)
	hookKey := failpoint.NewHookKey[string](name)
	faultErr := errors.New("fault error")

	// Only a hook is registered so far.
	hookFP := failpoint.New(hookKey)
	hookFP.Return("hook value")
	registry.Set(hookFP, failpoint.AnyScope)
	s.False(registry.Configured(), "a hook does not configure the registry")
	s.NoError(testFault.Fail(s.Context(), registry))
	s.False(switchKey.Trip(registry))

	// Now add a switch that is on and a fault key that returns an error.
	switchFP := failpoint.New(switchKey).On()
	faultFP := failpoint.New(testFault)
	faultFP.Return(faultErr)
	registry.Set(switchFP, failpoint.AnyScope)
	registry.Set(faultFP, failpoint.AnyScope)
	// Each key finds its own failpoint.
	s.Same(switchFP, registry.Get(switchKey, failpoint.AnyScope))
	s.Same(faultFP, registry.Get(testFault, failpoint.AnyScope))
	s.Same(hookFP, registry.Get(hookKey, failpoint.AnyScope))
	// Trip, Fail and Execute each use their own failpoint.
	s.True(switchKey.Trip(registry))
	s.ErrorIs(testFault.Fail(s.Context(), registry), faultErr)
	value, ok := hookKey.Execute(registry)
	s.Equal([2]any{"hook value", true}, [2]any{value, ok})

	// Removing the switch does not affect the other kinds.
	registry.Delete(switchKey, failpoint.AnyScope)
	s.False(switchKey.Trip(registry))
	s.ErrorIs(testFault.Fail(s.Context(), registry), faultErr)
}

func (s *registrySuite) TestNeverExecuted() {
	for _, tc := range []struct {
		name    string
		reached string
		execute func(*registrySuite, *failpoint.Registry)
	}{
		{"Trip without a registration", testSwitch.Name(), func(s *registrySuite, registry *failpoint.Registry) {
			s.False(testSwitch.Trip(registry))
		}},
		{"Trip with an enabled registration", scopeSwitch.Name(), func(s *registrySuite, registry *failpoint.Registry) {
			registry.Set(failpoint.New(scopeSwitch).On(), failpoint.AnyScope)
			s.Equal(failpoint.Keys(), registry.NeverExecuted())
			s.True(scopeSwitch.Trip(registry))
		}},
		{"Fail", testFault.Name(), func(s *registrySuite, registry *failpoint.Registry) {
			s.NoError(testFault.Fail(s.Context(), registry))
		}},
		{"FailWith", testFault.Name(), func(s *registrySuite, registry *failpoint.Registry) {
			s.NoError(testFault.FailWith(s.Context(), registry, "arg"))
		}},
		{"Hook with the same name as a switch", "", func(s *registrySuite, registry *failpoint.Registry) {
			hook := failpoint.NewHookKey[bool](testSwitch.Name())
			fp := failpoint.New(hook)
			fp.Return(true)
			registry.Set(fp, failpoint.AnyScope)
			value, ok := hook.Execute(registry)
			s.Equal([2]bool{true, true}, [2]bool{value, ok})
		}},
	} {
		s.Run(tc.name, func(s *registrySuite) {
			registry := failpoint.NewRegistry()
			keys := failpoint.Keys()
			s.Equal(keys, registry.NeverExecuted())

			tc.execute(s, registry)
			want := slices.DeleteFunc(keys, func(key failpoint.KeyInfo) bool { return key.Name == tc.reached })
			s.Equal(want, registry.NeverExecuted())
		})
	}
}

func (s *registrySuite) TestUndeclaredKeyDoesNotConfigureRegistry() {
	registry := failpoint.NewRegistry()
	key := failpoint.NewHookKey[int]("test.internal")
	registry.Set(failpoint.New(key), failpoint.AnyScope)
	s.False(registry.Configured())
}

func (s *registrySuite) TestNonemptyRulesConfigureRegistry() {
	registry := failpoint.NewRegistry()
	s.NoError(registry.SetRules(failpoint.RuleSet{}))
	s.False(registry.Configured())

	set := failpoint.RuleSet{Rules: []failpoint.Rule{{Key: "*"}}}
	s.NoError(registry.SetRules(set))
	s.True(registry.ClearRules(set))
	s.True(registry.Configured())
}

func (s *registrySuite) TestSetRejectsNilAndEmptyKey() {
	registry := failpoint.NewRegistry()
	fp := failpoint.New(testSwitch)
	registry.Set(fp, failpoint.AnyScope)

	s.Panics(func() { registry.Set((*failpoint.SwitchFailpoint)(nil), failpoint.AnyScope) })
	s.Panics(func() { registry.Set(new(failpoint.SwitchFailpoint), failpoint.AnyScope) })
	s.Panics(func() { registry.Set((*failpoint.Failpoint[string])(nil), failpoint.AnyScope) })
	s.Panics(func() { registry.Set(new(failpoint.Failpoint[string]), failpoint.AnyScope) })

	// A zero key cannot affect a valid registration.
	registry.Delete(failpoint.Switch{}, failpoint.AnyScope)
	s.Nil(registry.Get(failpoint.Switch{}, failpoint.AnyScope))
	s.Same(fp, registry.Get(testSwitch, failpoint.AnyScope))
}

// The fallback keeps the same key visible to readers while writers replace and delete a matcher.
func (s *registrySuite) TestConcurrentReadWrite() {
	const iterations = 2000
	registry := failpoint.NewRegistry()
	fallback := failpoint.New(testSwitch)
	registry.Set(fallback, failpoint.AnyScope)
	fp := failpoint.New(testSwitch)
	replacement := failpoint.New(testSwitch)
	matcher := tenant.Matches("acme")

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			for range iterations {
				registry.Set(fp, matcher)
				registry.Set(replacement, matcher)
				registry.Delete(testSwitch, matcher)
			}
		})
		wg.Go(func() {
			for range iterations {
				_ = registry.Get(testSwitch, matcher)
			}
		})
		wg.Go(func() {
			for range iterations {
				_ = testSwitch.Trip(registry, tenant.Is("acme"))
			}
		})
	}
	s.WaitGroup(&wg)
	s.Same(fallback, registry.Get(testSwitch, failpoint.AnyScope))
	s.Nil(registry.Get(testSwitch, matcher))
}
