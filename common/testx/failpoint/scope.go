package failpoint

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
)

// Dimension names one aspect that a call site can tell about an execution, such as the tenant it
// runs for. The package gives dimensions no meaning; the code that declares one does.
type Dimension struct {
	name string
}

// NewDimension returns the dimension with the given name. It panics on an empty name, which would
// make a Matcher that matches every execution.
func NewDimension(name string) Dimension {
	if name == "" {
		//nolint:forbidigo // an empty dimension name is a programming error
		panic("failpoint: empty dimension name")
	}
	return Dimension{name: name}
}

// Is returns the value that a call site reports for the dimension. The value can be of any
// string-based type, such as a namespace ID, and is compared as a string.
func (d Dimension) Is[V ~string](value V) ScopeValue {
	return ScopeValue{dimension: d, value: string(value)}
}

// Matches returns a Matcher for executions that report value for the dimension. The value can be
// of any string-based type, and is compared as a string. The zero Dimension matches every scope.
func (d Dimension) Matches[V ~string](value V) Matcher {
	if d == (Dimension{}) {
		return Matcher{}
	}
	return Matcher{pairs: []ScopeValue{d.Is(value)}}
}

// ScopeValue is a value of one dimension.
type ScopeValue struct {
	dimension Dimension
	value     string
}

// String returns the dimension and the value as name=value.
func (v ScopeValue) String() string {
	return v.dimension.name + "=" + v.value
}

// Scope is what a call site knows about an execution.
type Scope = []ScopeValue

// formatScope returns the values of the scope as space-separated name=value pairs.
func formatScope(scope Scope) string {
	if len(scope) == 0 {
		return "no scope"
	}
	parts := make([]string, len(scope))
	for i, v := range scope {
		parts[i] = v.String()
	}
	return strings.Join(parts, " ")
}

// Matcher selects executions that report all its pairs. The zero Matcher selects every execution.
// Matchers with the same pairs compare equal.
type Matcher struct {
	pairs []ScopeValue // Sorted by dimension name, with one pair per dimension.
}

// AnyScope is the Matcher of a failpoint that applies to every execution.
var AnyScope Matcher

// Equal reports whether the matchers have the same pairs.
func (m Matcher) Equal(other Matcher) bool {
	return slices.Equal(m.pairs, other.pairs)
}

// And combines two matchers. It panics if the result repeats a dimension.
func (m Matcher) And(other Matcher) Matcher {
	left, right := m.pairs, other.pairs
	pairs := make([]ScopeValue, 0, len(left)+len(right))
	for len(left) > 0 && len(right) > 0 {
		switch cmp.Compare(left[0].dimension.name, right[0].dimension.name) {
		case -1:
			pairs = append(pairs, left[0])
			left = left[1:]
		case 1:
			pairs = append(pairs, right[0])
			right = right[1:]
		default:
			//nolint:forbidigo // a repeated dimension is a programming error
			panic(fmt.Sprintf("failpoint: a matcher has dimension %q twice", left[0].dimension.name))
		}
	}
	pairs = append(pairs, left...)
	pairs = append(pairs, right...)
	return Matcher{pairs: pairs}
}

// addPair keeps pairs sorted by dimension for value equality. It returns false for a duplicate
// dimension.
func (m *Matcher) addPair(pair ScopeValue) bool {
	i, exists := slices.BinarySearchFunc(m.pairs, pair, func(a, b ScopeValue) int {
		return cmp.Compare(a.dimension.name, b.dimension.name)
	})
	if exists {
		return false
	}
	m.pairs = slices.Insert(m.pairs, i, pair)
	return true
}

// String returns the name=value pairs, or "any scope" for the zero Matcher.
func (m Matcher) String() string {
	if len(m.pairs) == 0 {
		return "any scope"
	}
	parts := make([]string, len(m.pairs))
	for i, pair := range m.pairs {
		parts[i] = pair.String()
	}
	return strings.Join(parts, " and ")
}

func (m Matcher) specificity() int {
	return len(m.pairs)
}

func (m Matcher) matches(scope Scope) bool {
	for _, pair := range m.pairs {
		if !slices.Contains(scope, pair) {
			return false
		}
	}
	return true
}

func (m Matcher) subsetOf(other Matcher) bool {
	return m.matches(other.pairs)
}
