package failpoint

import (
	"hash/fnv"
	"io"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// ruleList is one version of the rules. Only its caches and counters change.
type ruleList struct {
	seed  uint64
	rules []*ruleState
	// Get the emitter before passing a scope so variadic scopes can stay on the stack.
	emit func() *observerList
	// byKey caches the matching rules per key. It is unbounded: key names come from code, never
	// from request data such as an HTTP path.
	byKey syncMap[registryKey, []candidate]
	// missMu ensures activations are queued before any execution can use the candidates.
	missMu sync.Mutex
}

// newRuleList returns the list of set. A rule that equals one of prev keeps its state, unless the
// seed changed, since the state holds draws of the seed.
func newRuleList(set RuleSet, prev *ruleList, emit func() *observerList) *ruleList {
	next := &ruleList{seed: set.Seed, rules: make([]*ruleState, len(set.Rules)), emit: emit}
	for i, rule := range set.Rules {
		if kept := prev.find(set.Seed, rule); kept != nil {
			next.rules[i] = kept
			continue
		}
		rule.Errors = slices.Clone(rule.Errors)
		if rule.Delay != nil {
			rule.Delay = new(*rule.Delay)
		}
		next.rules[i] = &ruleState{Rule: rule}
	}
	return next
}

func (l *ruleList) sameAs(set RuleSet) bool {
	return l != nil && l.seed == set.Seed &&
		slices.EqualFunc(l.rules, set.Rules, func(s *ruleState, rule Rule) bool { return s.Equal(rule) })
}

func (l *ruleList) find(seed uint64, rule Rule) *ruleState {
	if l == nil || l.seed != seed {
		return nil
	}
	if i := slices.IndexFunc(l.rules, func(s *ruleState) bool { return s.Equal(rule) }); i >= 0 {
		return l.rules[i]
	}
	return nil
}

func (l *ruleList) candidates(key registryKey) []candidate {
	if cs, ok := l.byKey.load(key); ok {
		return cs
	}
	keysMu.Lock()
	info, declared := declaredKeys[key.name]
	keysMu.Unlock()
	if info.noChaos || (declared && info.kind != key.kind) {
		return nil
	}
	l.missMu.Lock()
	defer l.missMu.Unlock()
	if cs, ok := l.byKey.load(key); ok {
		return cs
	}
	name := keyName(key.name)
	var cs []candidate
	for _, rule := range l.rules {
		if rule.valueType().keyKind() != key.kind || !rule.Key.matches(name) {
			continue
		}
		st, created := rule.keyState(l.seed, name)
		if created {
			l.emit().enqueue(Event{Kind: EventActivation, Name: key.name, Active: st.activated}, nil, &rule.Rule)
		}
		cs = append(cs, candidate{rule: rule, key: st})
	}
	l.byKey.loadOrStore(key, cs)
	return cs
}

func (l *ruleList) fire(key registryKey, scope Scope) ruleResult {
	for _, c := range l.candidates(key) {
		if c.rule.Scope.matches(scope) {
			return c.fire(l, key.name, scope)
		}
	}
	return ruleResult{}
}

// ruleState is a rule with its state. The state lasts until the rule or the seed changes: a new
// list reuses the state of each unchanged rule.
type ruleState struct {
	Rule
	// keys holds the keyState per key name the rule applies to.
	keys syncMap[keyName, *keyState]
}

func (r *ruleState) keyState(seed uint64, name keyName) (*keyState, bool) {
	if st, ok := r.keys.load(name); ok {
		return st, false
	}
	mix := nameMix(string(name))
	st, loaded := r.keys.loadOrStore(name, &keyState{activated: draw(seed, mix, 0) < r.ActivationProbability, nameMix: mix})
	return st, !loaded
}

func nameMix(name string) uint64 {
	h := fnv.New64a()
	_, _ = io.WriteString(h, name)
	return h.Sum64()
}

// draw returns a number in [0, 1) that depends only on the seed, a key name's hash and n. Draw 0
// decides whether a rule activates the key. Draw n >= 1 decides whether the n-th execution of the
// key fires. The scope selects an execution's counter but is not hashed, so the same seed fires the
// same execution numbers in every scope.
func draw(seed, mix, n uint64) float64 {
	pcg := seededDraw(seed, mix, n)
	return float64(pcg.Uint64()>>11) / (1 << 53)
}

func seededDraw(seed, mix, n uint64) rand.PCG {
	var pcg rand.PCG
	pcg.Seed(seed^mix, n)
	return pcg
}

func sampleDelay(span DelayRange, seed, mix, n uint64) time.Duration {
	const delaySalt = 0x9e3779b97f4a7c15
	pcg := seededDraw(seed^delaySalt, mix, n)
	return span.Min + time.Duration(rand.New(&pcg).Uint64N(uint64(span.Max-span.Min)+1))
}

type candidate struct {
	rule *ruleState
	key  *keyState
}

type ruleResult struct {
	fired bool
	err   error
	delay time.Duration
}

func (c candidate) fire(list *ruleList, name string, scope Scope) ruleResult {
	if !c.key.activated {
		return ruleResult{}
	}
	n := c.key.counter(scope).Add(1)
	d := draw(list.seed, c.key.nameMix, n)
	var result ruleResult
	var action Action
	switch c.rule.valueType() {
	case ruleSwitch:
		if d < c.rule.Probability {
			result, action = ruleResult{fired: true}, ActionOn
		}
	case ruleDelay:
		if d < c.rule.Probability {
			result = ruleResult{fired: true, delay: sampleDelay(*c.rule.Delay, list.seed, c.key.nameMix, n)}
			action = ActionDelay
		}
	case ruleError:
		sum := 0.0
		for _, choice := range c.rule.Errors {
			sum += choice.Probability
			if d < sum {
				result, action = ruleResult{fired: true, err: choice.Err}, ActionError
				break
			}
		}
	default:
	}
	if result.fired {
		list.emit().enqueue(Event{Kind: EventFire, Name: name, Execution: n, Action: action}, scope, &c.rule.Rule)
	}
	return result
}

// maxScopeValues is the number of scope pairs that select a counter. Further pairs are ignored.
// maxScopes caps the counters per key and rule. Past it, new scopes share one counter, so which of
// their executions fire depends on arrival order.
const (
	maxScopeValues = 4
	maxScopes      = 1 << 14
)

// scopeKey identifies a scope's counter. The scope is not hashed into a draw, so it needn't be the
// same across runs; it only has to tell scopes apart within one run.
type scopeKey [maxScopeValues]ScopeValue

type keyState struct {
	activated bool
	nameMix   uint64
	counters  syncMap[scopeKey, *atomic.Uint64]
	scopes    atomic.Int64
	overflow  atomic.Uint64
}

func (k *keyState) counter(scope Scope) *atomic.Uint64 {
	var key scopeKey
	copy(key[:], scope)
	if c, ok := k.counters.load(key); ok {
		return c
	}
	if k.scopes.Load() >= maxScopes {
		return &k.overflow
	}
	c, loaded := k.counters.loadOrStore(key, new(atomic.Uint64))
	if !loaded {
		k.scopes.Add(1)
	}
	return c
}
