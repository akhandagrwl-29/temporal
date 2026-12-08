package failpoint

import (
	"maps"
	"slices"
	"sync"
	"sync/atomic"
)

type registryKey struct {
	name string
	kind keyKind
}

// registration is a failpoint and the executions that it applies to.
type registration struct {
	matcher Matcher
	entry   entry
	handle  Handle
}

// Registry manages failpoint instances.
// It supports concurrent registration and queries using immutable snapshots of registrations.
type Registry struct {
	writeMu sync.Mutex
	// failpoints holds the registrations of each key and is nil when empty. A key has few
	// registrations, so lookup walks them.
	failpoints atomic.Pointer[map[registryKey][]*registration]

	rulesMu sync.Mutex
	// rules holds the rules that SetRules set, nil when there are none. Executions read it without
	// a lock; SetRules replaces it whole.
	rules atomic.Pointer[ruleList]

	configured atomic.Bool
	executed   syncMap[registryKey, struct{}]
	observers  observerHub
}

// NewRegistry creates a new failpoint registry for testing.
func NewRegistry() *Registry {
	return &Registry{}
}

// Get retrieves the failpoint that is registered for key with exactly matcher. Returns the zero
// handle if not found.
func (r *Registry) Get[F Handle](key KeyOf[F], matcher Matcher) F {
	var none F
	snapshot := r.failpoints.Load()
	if snapshot == nil {
		return none
	}
	for _, reg := range (*snapshot)[key.registryKey()] {
		if !reg.matcher.Equal(matcher) {
			continue
		}
		if fp, ok := reg.handle.(F); ok {
			return fp
		}
		break
	}
	return none
}

// lookup returns the most specific match, breaking ties by registration order, even if it is off.
func (r *Registry) lookup(key registryKey, scope Scope) entry {
	if key.name != "" && (key.kind == kindSwitch || key.kind == kindFault) {
		// After the first execution, recording is a lock-free lookup with no allocation.
		if _, ok := r.executed.load(key); !ok {
			r.executed.loadOrStore(key, struct{}{})
		}
	}
	snapshot := r.failpoints.Load()
	if snapshot == nil {
		return nil
	}
	regs := (*snapshot)[key]
	var best entry
	bestSpecificity := -1
	for _, reg := range regs {
		if specificity := reg.matcher.specificity(); specificity > bestSpecificity && reg.matcher.matches(scope) {
			best, bestSpecificity = reg.entry, specificity
		}
	}
	if best == nil {
		// No registration applies: tell the ones that record why they did not fire.
		for _, reg := range regs {
			reg.entry.misses().noteMiss(scope)
		}
	}
	return best
}

// Set registers fp for its key and matcher, replacing the failpoint registered for the same key
// and matcher, if any. It disables a replaced failpoint and panics if fp is nil or its key has an
// empty name. The returned function removes and disables this registration if it is still current.
// Setting the same failpoint for the same matcher keeps the existing registration.
func (r *Registry) Set[F Handle](fp F, matcher Matcher) (remove func()) {
	e := fp.asEntry()
	if e == nil {
		//nolint:forbidigo // registering a nil failpoint is a programming error
		panic("failpoint: nil failpoint")
	}
	key := e.registryKey()
	if key.name == "" {
		//nolint:forbidigo // registering a failpoint with an empty key name is a programming error
		panic("failpoint: empty key name")
	}
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	var current map[registryKey][]*registration
	if snapshot := r.failpoints.Load(); snapshot != nil {
		current = *snapshot
	}
	regs := current[key]
	i := slices.IndexFunc(regs, func(reg *registration) bool { return reg.matcher.Equal(matcher) })
	if i >= 0 && regs[i].entry == e {
		registered := regs[i]
		return func() { r.compareAndDelete(key, matcher, registered) }
	}
	registered := &registration{matcher: matcher, entry: e, handle: fp}
	next := maps.Clone(current)
	if next == nil {
		next = make(map[registryKey][]*registration)
	}
	var replaced entry
	if i >= 0 {
		replaced = regs[i].entry
		regs = slices.Clone(regs)
		regs[i] = registered
	} else {
		regs = append(slices.Clip(regs), registered)
	}
	next[key] = regs
	r.failpoints.Store(&next)
	if (key.kind == kindSwitch || key.kind == kindFault) && !r.configured.Load() {
		r.configured.Store(true)
	}
	if replaced != nil {
		replaced.Disable()
	}
	return func() { r.compareAndDelete(key, matcher, registered) }
}

// Delete removes and disables the failpoint registered for key and matcher.
func (r *Registry) Delete(key anyKey, matcher Matcher) {
	r.compareAndDelete(key.registryKey(), matcher, nil)
}

func (r *Registry) compareAndDelete(key registryKey, matcher Matcher, expected *registration) {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	snapshot := r.failpoints.Load()
	if snapshot == nil {
		return
	}
	regs := (*snapshot)[key]
	for i, reg := range regs {
		if !reg.matcher.Equal(matcher) || (expected != nil && reg != expected) {
			continue
		}
		next := maps.Clone(*snapshot)
		if len(regs) == 1 {
			delete(next, key)
		} else {
			next[key] = slices.Delete(slices.Clone(regs), i, i+1)
		}
		if len(next) == 0 {
			r.failpoints.Store(nil)
		} else {
			r.failpoints.Store(&next)
		}
		reg.entry.Disable()
		return
	}
}

// SetRules replaces the registry's rules and their seed. The registry consults the rules for a key
// only when no registered failpoint applies to its scope, so a test's failpoint always wins
// over a rule.
//
// The first rule that matches the key and the scope decides, even if it did not activate the key. A
// rule with an ActivationProbability of 0 therefore keeps a key out of the rules after it.
//
// SetRules returns an error for a rule that an earlier rule always decides first, such as an exact
// key after a pattern that matches it, since it could never fire.
//
// SetRules changes nothing and returns an error if a rule is invalid. An exact key must be declared
// and match the rule's key kind. Rules for the same key kind cannot share a key and scope.
// A pattern that matches no key is valid. An empty RuleSet clears the rules.
//
// A rule equal to one in the previous list keeps its execution counters, unless the seed changes.
// Any other rule starts with fresh counters and fresh activation decisions. SetRules copies
// installed rules' Errors slices and Delay ranges.
func (r *Registry) SetRules(set RuleSet) error {
	if err := set.validate(); err != nil {
		return err
	}
	r.rulesMu.Lock()
	defer r.rulesMu.Unlock()
	prev := r.rules.Load()
	switch {
	case len(set.Rules) == 0:
		r.rules.Store(nil)
	case !prev.sameAs(set):
		r.rules.Store(newRuleList(set, prev, r.observers.snapshot))
		r.configured.Store(true)
	default:
	}
	return nil
}

// ClearRules removes the rules if they are still those of set, and reports whether it did. An owner
// of rules uses it to remove its own, and leaves the rules that someone replaced them with.
func (r *Registry) ClearRules(set RuleSet) bool {
	r.rulesMu.Lock()
	defer r.rulesMu.Unlock()
	if !r.rules.Load().sameAs(set) {
		return false
	}
	r.rules.Store(nil)
	return true
}

// fireRule returns the result of the first rule that matches the key and the scope.
func (r *Registry) fireRule(key registryKey, scope Scope) ruleResult {
	// A zero key has no name, which a pattern would otherwise match.
	if r == nil || key.name == "" {
		return ruleResult{}
	}
	if list := r.rules.Load(); list != nil {
		return list.fire(key, scope)
	}
	return ruleResult{}
}

// NeverExecuted returns declared keys that no Trip, Fail, or FailWith call reached on this registry,
// sorted by name. Reaching a key counts even if no failpoint or rule fires.
func (r *Registry) NeverExecuted() []KeyInfo {
	var never []KeyInfo
	for _, key := range Keys() {
		if _, ok := r.executed.load(registryKey{name: key.Name, kind: keyKind(key.Kind)}); !ok {
			never = append(never, key)
		}
	}
	return never
}

// Configured reports whether a switch, fault, or nonempty rule set has ever been installed.
func (r *Registry) Configured() bool {
	return r.configured.Load()
}
