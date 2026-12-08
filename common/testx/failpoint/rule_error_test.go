package failpoint_test

import (
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"go.temporal.io/testx/failpoint"
)

var (
	errorRuleKey = failpoint.NewFaultKey("errrule.a", "A fault key for rule tests.")
	noChaosFault = failpoint.NewFaultKey("errrule.nochaos", "A NoChaos fault key for rule tests.", failpoint.NoChaos)
	errBoom      = errors.New("boom")
	errBang      = errors.New("bang")
)

type errorWithPayload struct{ payload any }

func (errorWithPayload) Error() string { return "error with payload" }

type zeroLengthArrayError [0]struct{ Data []byte }

func (zeroLengthArrayError) Error() string { return "zero-length array error" }

func errorRule(key failpoint.KeyPattern, choices ...failpoint.ErrorChoice) failpoint.Rule {
	return failpoint.Rule{Key: key, ActivationProbability: 1, Errors: choices}
}

func (s *rulesSuite) TestWeightedErrorDraws() {
	rule := errorRule("errrule.a",
		failpoint.ErrorChoice{Err: errBoom, Probability: 0.4},
		failpoint.ErrorChoice{Err: errBang, Probability: 0.3},
	)
	reversed := rule
	reversed.Errors = []failpoint.ErrorChoice{rule.Errors[1], rule.Errors[0]}
	zeroWeight := errorRule("errrule.a",
		failpoint.ErrorChoice{Err: errBoom, Probability: 0},
		failpoint.ErrorChoice{Err: errBang, Probability: 1},
	)
	for _, tc := range []struct {
		name string
		rule failpoint.Rule
		want string
	}{
		{"weighted errors", rule, "bg-gbgg-gb--gbgbg-bbb-bgbbb-b-gb"},
		{"reversed choices", reversed, "gb-bgbb-bg--bgbbb-ggg-bbggg-g-bg"},
		{"zero weight", zeroWeight, strings.Repeat("g", 32)},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			registry := s.newRulesRegistry(3, tc.rule)
			ctx := s.Context()
			var sequence strings.Builder
			for i := range 32 {
				if i == 8 {
					equal := tc.rule
					equal.Errors = slices.Clone(equal.Errors)
					s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 3, Rules: []failpoint.Rule{equal}}))
				}
				switch err := errorRuleKey.Fail(ctx, registry); err {
				case errBoom:
					sequence.WriteByte('b')
				case errBang:
					sequence.WriteByte('g')
				case nil:
					sequence.WriteByte('-')
				default:
					s.FailNow("unexpected error", "%v", err)
				}
			}
			s.Equal(tc.want, sequence.String())
		})
	}
}

func (s *rulesSuite) TestErrorRuleValidation() {
	boom := failpoint.ErrorChoice{Err: errBoom, Probability: 0.5}
	hook := failpoint.NewHookKey[error]("errrule.hook")
	for _, tc := range []struct {
		name    string
		rule    failpoint.Rule
		wantErr string
	}{
		{"fault key", errorRule("errrule.a", boom), ""},
		{"NoChaos fault key", errorRule("errrule.nochaos", boom), "NoChaos"},
		{"switch key", errorRule("test.switch", boom), `failpoint rule key "test.switch" is not a fault key`},
		{"hook key", errorRule(failpoint.KeyPattern(hook.Name()), boom), `"errrule.hook" is not declared`},
		{"switch probability", failpoint.Rule{Key: "errrule.a", Probability: 0.5, Errors: []failpoint.ErrorChoice{boom}}, "Probability must be 0"},
		{"total of one", errorRule("errrule.a", boom, failpoint.ErrorChoice{Err: errBang, Probability: 0.5}), ""},
		{"total above one", errorRule("errrule.a", boom, failpoint.ErrorChoice{Err: errBang, Probability: 0.6}), "more than 1"},
		{"total within rounding tolerance", errorRule("errrule.a", boom, failpoint.ErrorChoice{Err: errBang, Probability: math.Nextafter(1, 2) - 0.5}), ""},
		{"negative weight", errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: -0.1}), "error probability -0.1"},
		{"NaN weight", errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: math.NaN()}), "error probability NaN"},
		{"nil error", errorRule("errrule.a", failpoint.ErrorChoice{Probability: 1}), "nil error"},
		{"typed-nil error", errorRule("errrule.a", failpoint.ErrorChoice{Err: (*errorWithPayload)(nil), Probability: 1}), "typed-nil error"},
		{"duplicate error", errorRule("errrule.a", boom, boom), "duplicate error"},
		{"incomparable interface field", errorRule("errrule.a", failpoint.ErrorChoice{Err: errorWithPayload{payload: []int{1}}, Probability: 1}), "not comparable"},
		{"incomparable zero-length array", errorRule("errrule.a", failpoint.ErrorChoice{Err: zeroLengthArrayError{}, Probability: 1}), "not comparable"},
		{"incomparable array in an interface field", errorRule("errrule.a", failpoint.ErrorChoice{Err: errorWithPayload{payload: zeroLengthArrayError{}}, Probability: 1}), "not comparable"},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			err := failpoint.NewRegistry().SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{tc.rule}})
			if tc.wantErr != "" {
				s.ErrorContains(err, tc.wantErr)
				return
			}
			s.NoError(err)
		})
	}
}

func (s *rulesSuite) TestRuleKindFilteringAndRegistrationPrecedence() {
	alwaysSwitch := failpoint.Rule{Key: "*", ActivationProbability: 1, Probability: 1}
	alwaysError := errorRule("*", failpoint.ErrorChoice{Err: errBoom, Probability: 1})
	const delay = time.Second
	alwaysDelay := failpoint.Rule{
		Key: "*", ActivationProbability: 1, Probability: 1,
		Delay: &failpoint.DelayRange{Min: delay, Max: delay},
	}
	type outcome struct {
		switchOn bool
		err      error
		delay    time.Duration
	}
	for _, tc := range []struct {
		name     string
		rules    []failpoint.Rule
		register bool
		enabled  bool
		tenant   string
		want     outcome
	}{
		{name: "switch rule only", rules: []failpoint.Rule{alwaysSwitch}, want: outcome{switchOn: true}},
		{name: "error rule only", rules: []failpoint.Rule{alwaysError}, want: outcome{err: errBoom}},
		{name: "delay rule only", rules: []failpoint.Rule{alwaysDelay}, want: outcome{delay: delay}},
		{name: "switch rule before delay rule", rules: []failpoint.Rule{alwaysSwitch, alwaysDelay}, want: outcome{switchOn: true, delay: delay}},
		{name: "delay rule before switch rule", rules: []failpoint.Rule{alwaysDelay, alwaysSwitch}, want: outcome{switchOn: true, delay: delay}},
		{name: "disabled fault registration overrides delay rule", rules: []failpoint.Rule{alwaysDelay}, register: true, tenant: "acme"},
		{name: "switch rule before error rule", rules: []failpoint.Rule{alwaysSwitch, alwaysError}, want: outcome{switchOn: true, err: errBoom}},
		{name: "error rule before switch rule", rules: []failpoint.Rule{alwaysError, alwaysSwitch}, want: outcome{switchOn: true, err: errBoom}},
		{name: "disabled registrations apply", rules: []failpoint.Rule{alwaysSwitch, alwaysError}, register: true, tenant: "acme"},
		{
			name: "enabled registrations apply", rules: []failpoint.Rule{{Key: "*"}, alwaysError},
			register: true, enabled: true, tenant: "acme", want: outcome{switchOn: true, err: errBang},
		},
		{
			name: "registrations in another scope", rules: []failpoint.Rule{alwaysSwitch, alwaysError},
			register: true, tenant: "globex", want: outcome{switchOn: true, err: errBoom},
		},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			s.Synctest(func(s *rulesSuite) {
				registry := s.newRulesRegistry(1, tc.rules...)
				if tc.register {
					switchFP, faultFP := failpoint.New(testSwitch), failpoint.New(errorRuleKey)
					if tc.enabled {
						switchFP.On()
						faultFP.Return(errBang)
					}
					registry.Set(switchFP, tenant.Matches("acme"))
					registry.Set(faultFP, tenant.Matches("acme"))
				}
				scope := tenant.Is(tc.tenant)
				switchOn := testSwitch.Trip(registry, scope)
				start := time.Now()
				err := errorRuleKey.FailWith(s.Context(), registry, nil, scope)
				s.Equal(tc.want, outcome{switchOn: switchOn, err: err, delay: time.Since(start)})
				start = time.Now()
				s.False(noChaosSwitch.Trip(registry, scope))
				s.NoError(noChaosFault.Fail(s.Context(), registry, scope))
				s.False(failpoint.Switch{}.Trip(registry, scope))
				s.NoError(failpoint.FaultKey{}.Fail(s.Context(), registry, scope))
				_, fired := failpoint.NewHookKey[error](errorRuleKey.Name()).Execute(registry, scope)
				s.False(fired)
				s.False(failpoint.UndeclaredSwitch(errorRuleKey.Name()).Trip(registry, scope))
				s.Zero(time.Since(start))
			})
		})
	}
}

func (s *rulesSuite) TestFirstMatchingErrorRuleDecides() {
	first := errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: 1})
	first.Scope = tenant.Matches("acme").And(region.Matches("eu"))
	first.ActivationProbability = 0
	later := errorRule("errrule.a", failpoint.ErrorChoice{Err: errBang, Probability: 1})
	registry := s.newRulesRegistry(1, first, later)

	s.NoError(errorRuleKey.Fail(s.Context(), registry, tenant.Is("acme"), region.Is("eu")))
	s.Same(errBang, errorRuleKey.Fail(s.Context(), registry, tenant.Is("acme")))
}

func (s *rulesSuite) TestSetRulesCopiesErrors() {
	rule := errorRule("errrule.a", failpoint.ErrorChoice{Err: errBoom, Probability: 1})
	registry := s.newRulesRegistry(1, rule)
	rule.Errors[0] = failpoint.ErrorChoice{Err: errBang, Probability: 0}
	s.Same(errBoom, errorRuleKey.Fail(s.Context(), registry))
}

func (s *rulesSuite) TestErrorRuleConflicts() {
	boom := failpoint.ErrorChoice{Err: errBoom, Probability: 1}
	for _, tc := range []struct {
		name    string
		rules   []failpoint.Rule
		wantErr string
	}{
		{"switch pattern before exact fault", []failpoint.Rule{{Key: "*"}, errorRule("errrule.a", boom)}, ""},
		{"error pattern before exact switch", []failpoint.Rule{errorRule("*", boom), {Key: "test.switch"}}, ""},
		{"error pattern before exact fault", []failpoint.Rule{errorRule("*", boom), errorRule("errrule.a", boom)}, "never reached"},
		{"duplicate error rules", []failpoint.Rule{errorRule("*", boom), errorRule("*", failpoint.ErrorChoice{Err: errBang, Probability: 1})}, "duplicate failpoint rule"},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			err := failpoint.NewRegistry().SetRules(failpoint.RuleSet{Rules: tc.rules})
			if tc.wantErr != "" {
				s.ErrorContains(err, tc.wantErr)
				return
			}
			s.NoError(err)
		})
	}
}

func (s *rulesSuite) TestErrorRuleEqual() {
	boom := failpoint.ErrorChoice{Err: errBoom, Probability: 0.5}
	bang := failpoint.ErrorChoice{Err: errBang, Probability: 0.5}
	rule := errorRule("errrule.a", boom, bang)
	for _, tc := range []struct {
		name    string
		choices []failpoint.ErrorChoice
		want    bool
	}{
		{"equal choices", []failpoint.ErrorChoice{boom, bang}, true},
		{"different order", []failpoint.ErrorChoice{bang, boom}, false},
		{"different weight", []failpoint.ErrorChoice{{Err: errBoom, Probability: 0.25}, bang}, false},
		{"same message from a different error", []failpoint.ErrorChoice{{Err: errors.New("boom"), Probability: 0.5}, bang}, false},
		{"no choices", nil, false},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			s.Equal(tc.want, rule.Equal(errorRule("errrule.a", tc.choices...)))
		})
	}
	s.Run("incomparable error", func(s *rulesSuite) {
		invalid := errorRule("errrule.a", failpoint.ErrorChoice{Err: errorWithPayload{payload: zeroLengthArrayError{}}, Probability: 1})
		s.False(invalid.Equal(invalid))
	})
}

func (s *rulesSuite) TestResolveErrorRules() {
	catalog := map[string]error{"Boom": errBoom, "Bang": errBang}
	for _, tc := range []struct {
		name    string
		fields  map[string]any
		want    []failpoint.ErrorChoice
		wantErr string
	}{
		{"sorted names and a zero weight", map[string]any{"errors": map[string]any{"Boom": 0.25, "Bang": 0}}, []failpoint.ErrorChoice{{Err: errBang}, {Err: errBoom, Probability: 0.25}}, ""},
		{"null weight", map[string]any{"errors": map[string]any{"Boom": nil}}, nil, `error "Boom" requires a numeric probability`},
		{"unknown name", map[string]any{"errors": map[string]any{"Unknown": 1}}, nil, `unknown error "Unknown"; known errors: Bang, Boom`},
		{"empty errors", map[string]any{"errors": map[string]any{}}, nil, "errors must not be empty"},
		{"probability with errors", map[string]any{"errors": map[string]any{"Boom": 1}, "probability": 0}, nil, "probability is not allowed with errors"},
		{"null probability with errors", map[string]any{"errors": map[string]any{"Boom": 1}, "Probability": nil}, nil, "probability is not allowed with errors"},
		{"invalid total", map[string]any{"errors": map[string]any{"Boom": 0.5, "Bang": 1}}, nil, "more than 1"},
	} {
		s.Run(tc.name, func(s *rulesSuite) {
			tc.fields["key"], tc.fields["activationProbability"] = errorRuleKey.Name(), 1
			spec, err := failpoint.DecodeRules(map[string]any{"rules": []any{tc.fields}})
			s.NoError(err)
			set, err := spec.Resolve(nil, 1, catalog)
			if tc.wantErr != "" {
				s.ErrorContains(err, tc.wantErr)
				return
			}
			s.NoError(err)
			s.Equal(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{errorRule("errrule.a", tc.want...)}}, set)
		})
	}
}
