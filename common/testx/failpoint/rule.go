package failpoint

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"
)

type keyName string

// KeyPattern selects keys by name. "*" matches any text, including none, anywhere in the name;
// there is no other syntax. A pattern without "*" names one key exactly. Key names cannot contain
// "*", so every key name is also the pattern that selects only that key.
type KeyPattern string

func (p KeyPattern) exact() bool {
	return !strings.Contains(string(p), "*")
}

func (p KeyPattern) matches(name keyName) bool {
	parts := strings.Split(string(p), "*")
	text := string(name)
	if len(parts) == 1 {
		return string(p) == text
	}
	if !strings.HasPrefix(text, parts[0]) {
		return false
	}
	text = text[len(parts[0]):]
	last := parts[len(parts)-1]
	for _, part := range parts[1 : len(parts)-1] {
		i := strings.Index(text, part)
		if i < 0 {
			return false
		}
		text = text[i+len(part):]
	}
	return strings.HasSuffix(text, last)
}

// RuleSet is the rules of a registry and the seed of their draws. A seed only means something
// together with its rules.
type RuleSet struct {
	Seed  uint64
	Rules []Rule
}

func (s RuleSet) validate() error {
	rules := s.Rules
	for n, rule := range rules {
		if err := rule.validate(); err != nil {
			return err
		}
		for _, earlier := range rules[:n] {
			if earlier.Key == rule.Key && earlier.Scope.Equal(rule.Scope) && earlier.valueType().keyKind() == rule.valueType().keyKind() {
				return fmt.Errorf("duplicate failpoint rule for key %q with scope %s and the same kind", rule.Key, rule.Scope)
			}
			if earlier.shadows(rule) {
				return fmt.Errorf("failpoint rule for key %q and scope %s is never reached: the earlier rule for key %q and scope %s decides first",
					rule.Key, rule.Scope, earlier.Key, earlier.Scope)
			}
		}
	}
	return nil
}

func validateExactKey(name string, valueType ruleValueType) error {
	keysMu.Lock()
	defer keysMu.Unlock()
	if info, ok := declaredKeys[name]; ok {
		kind := valueType.keyKind()
		if info.kind != kind {
			if kind == kindFault {
				return fmt.Errorf("failpoint rule key %q is not a fault key", name)
			}
			return fmt.Errorf("failpoint rule key %q is not a switch", name)
		}
		if info.noChaos {
			return fmt.Errorf("failpoint rule key %q is declared NoChaos; rules never fire it", name)
		}
		return nil
	}
	return fmt.Errorf("failpoint rule key %q is not declared; declared keys: %s",
		name, strings.Join(slices.Sorted(maps.Keys(declaredKeys)), ", "))
}

// ErrorChoice is an error a rule can return and its per-execution probability.
type ErrorChoice struct {
	// Err is returned as it is. It must be non-nil, comparable, and unique within the rule.
	Err         error
	Probability float64
}

// DelayRange is an inclusive range sampled uniformly at nanosecond resolution.
type DelayRange struct {
	Min, Max time.Duration
}

type ruleValueType uint8

const (
	ruleSwitch ruleValueType = iota
	ruleError
	ruleDelay
)

func (t ruleValueType) keyKind() keyKind {
	switch t {
	case ruleSwitch:
		return kindSwitch
	case ruleError, ruleDelay:
		return kindFault
	default:
		return kindUnknown
	}
}

// Rule fires matching keys at random. First a key is activated with ActivationProbability, once per
// key and rule. Each execution of an activated key then draws against Probability or Errors.
// All draws depend only on the seed, the key name and the execution number.
type Rule struct {
	// Key selects switches, or fault keys when Errors or Delay is set. A pattern never matches a key
	// declared NoChaos, and a rule that names one is an error.
	Key KeyPattern
	// Scope selects the executions the rule applies to. The zero Matcher selects all of them.
	Scope Matcher
	// ActivationProbability is the probability, in [0, 1], that a matching key is activated. The draw
	// is per key name and rule, and holds until the rule or the seed changes.
	ActivationProbability float64
	// Probability is the probability, in [0, 1], that an activated switch or delay rule fires.
	// It must be zero when Errors has choices.
	Probability float64
	// Errors lists choices in draw order. Unassigned probability yields no error.
	Errors []ErrorChoice
	// Delay makes this a delay rule. It cannot be combined with Errors.
	Delay *DelayRange
}

func (r Rule) valueType() ruleValueType {
	if r.Delay != nil {
		return ruleDelay
	}
	if len(r.Errors) > 0 {
		return ruleError
	}
	return ruleSwitch
}

func (r Rule) validate() error {
	if r.Key == "" {
		return errors.New("failpoint rule key must not be empty")
	}
	valueType := r.valueType()
	if r.Key.exact() {
		if err := validateExactKey(string(r.Key), valueType); err != nil {
			return err
		}
	}
	for _, p := range []float64{r.ActivationProbability, r.Probability} {
		if math.IsNaN(p) || p < 0 || p > 1 {
			return fmt.Errorf("failpoint rule probability %v for key %q is not in [0, 1]", p, r.Key)
		}
	}
	switch valueType {
	case ruleError:
		return r.validateErrors()
	case ruleDelay:
		return r.validateDelay()
	default:
		return nil
	}
}

func (r Rule) validateDelay() error {
	switch {
	case len(r.Errors) > 0:
		return fmt.Errorf("failpoint rule for key %q cannot combine Delay with Errors", r.Key)
	case r.Delay.Min < 0:
		return fmt.Errorf("failpoint rule delay for key %q: minimum must be nonnegative", r.Key)
	case r.Delay.Max <= 0:
		return fmt.Errorf("failpoint rule delay for key %q: maximum must be positive", r.Key)
	case r.Delay.Max < r.Delay.Min:
		return fmt.Errorf("failpoint rule delay for key %q: maximum must be at least the minimum", r.Key)
	default:
		return nil
	}
}

// maxErrorSum tolerates rounding of probabilities that add up to 1.
const maxErrorSum = 1 + 1e-9

func (r Rule) validateErrors() error {
	if r.Probability != 0 {
		return fmt.Errorf("failpoint rule for key %q has Errors, so its Probability must be 0", r.Key)
	}
	sum := 0.0
	for i, choice := range r.Errors {
		if choice.Err == nil {
			return fmt.Errorf("failpoint rule for key %q has a nil error", r.Key)
		}
		value := reflect.ValueOf(choice.Err)
		switch value.Kind() {
		case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
			if value.IsNil() {
				return fmt.Errorf("failpoint rule for key %q has a typed-nil error of type %T", r.Key, choice.Err)
			}
		default:
		}
		if !isComparableValue(value) {
			return fmt.Errorf("failpoint rule for key %q has an error of type %T with a value that is not comparable", r.Key, choice.Err)
		}
		if math.IsNaN(choice.Probability) || choice.Probability < 0 || choice.Probability > 1 {
			return fmt.Errorf("failpoint rule error probability %v for key %q is not in [0, 1]", choice.Probability, r.Key)
		}
		for _, earlier := range r.Errors[:i] {
			if earlier.Err == choice.Err {
				return fmt.Errorf("failpoint rule for key %q has a duplicate error %q", r.Key, choice.Err)
			}
		}
		sum += choice.Probability
	}
	if sum > maxErrorSum {
		return fmt.Errorf("failpoint rule error probabilities for key %q add up to %v, more than 1", r.Key, sum)
	}
	return nil
}

// Check both static types and values held by interface fields. An array type must be comparable
// even when it has no elements.
func isComparableValue(value reflect.Value) bool {
	if !value.IsValid() {
		return true
	}
	if !value.Type().Comparable() {
		return false
	}
	switch value.Kind() {
	case reflect.Interface:
		return isComparableValue(value.Elem())
	case reflect.Array:
		for i := range value.Len() {
			if !isComparableValue(value.Index(i)) {
				return false
			}
		}
	case reflect.Struct:
		for _, field := range value.Fields() {
			if !isComparableValue(field) {
				return false
			}
		}
	default:
	}
	return true
}

// Equal compares rules, including delay ranges and the order of their error choices.
// Incomparable errors are unequal.
func (r Rule) Equal(other Rule) bool {
	return r.Key == other.Key && r.Scope.Equal(other.Scope) &&
		r.ActivationProbability == other.ActivationProbability && r.Probability == other.Probability &&
		(r.Delay == other.Delay || (r.Delay != nil && other.Delay != nil && *r.Delay == *other.Delay)) &&
		slices.EqualFunc(r.Errors, other.Errors, func(a, b ErrorChoice) bool {
			return isComparableValue(reflect.ValueOf(a.Err)) && isComparableValue(reflect.ValueOf(b.Err)) && a == b
		})
}

// shadows reports whether r decides every execution that later could, so later is never reached. It
// is conservative: it compares key patterns as text, which finds a pattern before an exact name and
// a pattern before a narrower one, and it does not find every case.
func (r Rule) shadows(later Rule) bool {
	return r.valueType().keyKind() == later.valueType().keyKind() &&
		r.Key.matches(keyName(later.Key)) && r.Scope.subsetOf(later.Scope)
}
