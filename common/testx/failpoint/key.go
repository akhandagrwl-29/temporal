package failpoint

import "context"

// keyBase is what the keys of every kind have in common. A hook key is undeclared, so its
// description is empty.
type keyBase struct {
	name        string
	description string
}

// Name returns the failpoint name.
func (k keyBase) Name() string {
	return k.name
}

// Description says where the failpoint fires and what tests use it for, as given to the key's
// constructor. It is empty for an undeclared key.
func (k keyBase) Description() string {
	return k.description
}

func (k keyBase) String() string {
	return k.name
}

// KeyOf associates a key with its failpoint type.
type KeyOf[F Handle] interface {
	anyKey
	newHandle() F
}

type anyKey interface {
	Name() string
	registryKey() registryKey
}

// Switch is the key of a failpoint that makes code take an alternate branch. A switch is either on
// or off and carries no value.
type Switch struct {
	keyBase
}

// NewSwitch declares a named switch. It panics on duplicate names, wildcards, or an empty name or
// description. An empty name is reserved for the zero key.
func NewSwitch(name, description string, opts ...KeyOption) Switch {
	declare(name, description, kindSwitch, opts)
	return Switch{keyBase{name: name, description: description}}
}

func (k Switch) registryKey() registryKey {
	return registryKey{name: k.name, kind: kindSwitch}
}

func (k Switch) newHandle() *SwitchFailpoint {
	return &SwitchFailpoint{fp: &Failpoint[bool]{key: k.registryKey()}}
}

// Trip reports whether the switch is on for the scope. Among the failpoints registered for the key,
// the one whose matcher matches the scope applies; one without a matcher applies when no other
// matches. A failpoint that applies decides, even when it is off. Otherwise the first rule that
// matches the key and the scope decides; see Registry.SetRules.
//
// A nil Registry has no failpoints and no rules.
func (k Switch) Trip(registry *Registry, scope ...ScopeValue) bool {
	key := k.registryKey()
	if fp := lookupRegistered[bool](registry, key, scope); fp != nil {
		on, _, _ := fp.execute(context.Background(), &registry.observers, nil, scope)
		return on
	}
	return registry.fireRule(key, scope).fired
}

// FaultKey is the key of a failpoint that can inject an error or hold an execution.
type FaultKey struct {
	keyBase
}

// NewFaultKey declares a fault key with the same name and description requirements as NewSwitch.
func NewFaultKey(name, description string, opts ...KeyOption) FaultKey {
	declare(name, description, kindFault, opts)
	return FaultKey{keyBase{name: name, description: description}}
}

func (k FaultKey) registryKey() registryKey {
	return registryKey{name: k.name, kind: kindFault}
}

func (k FaultKey) newHandle() *Failpoint[error] {
	return &Failpoint[error]{key: k.registryKey()}
}

// Fail returns the configured error, or nil if no error is injected. When no registered failpoint
// applies, the first matching rule decides. A wait interrupted by ctx returns ctx.Err().
// A nil Registry has no failpoints or rules.
func (k FaultKey) Fail(ctx context.Context, registry *Registry, scope ...ScopeValue) error {
	return k.FailWith(ctx, registry, nil, scope...)
}

// FailWith is Fail with an argument for callbacks configured by CallWith.
func (k FaultKey) FailWith(ctx context.Context, registry *Registry, arg any, scope ...ScopeValue) error {
	if registry == nil {
		return nil
	}
	key := k.registryKey()
	if fp := lookupRegistered[error](registry, key, scope); fp != nil {
		value, _, err := fp.execute(ctx, &registry.observers, arg, scope)
		if err != nil {
			return err
		}
		return value
	}
	result := registry.fireRule(key, scope)
	if result.delay > 0 {
		return (actionConfig[error]{action: ActionPause, duration: result.delay}).holdUntilReleased(ctx)
	}
	return result.err
}

// HookKey is the key of a test hook, a value that a test supplies to a call site.
// Code other than testhooks should use a Switch or FaultKey.
type HookKey[T any] struct {
	keyBase
}

// NewHookKey creates a test hook key without declaring it for rules.
func NewHookKey[T any](name string) HookKey[T] {
	return HookKey[T]{keyBase{name: name}}
}

func (k HookKey[T]) registryKey() registryKey {
	return registryKey{name: k.name, kind: kindHook}
}

func (k HookKey[T]) newHandle() *Failpoint[T] {
	return &Failpoint[T]{key: k.registryKey()}
}

// Execute returns the configured value and true, or the zero value and false if no enabled
// failpoint applies. It uses the same scope matching as Switch.Trip. Callbacks receive
// context.Background(). Rules never fire hook keys.
//
// A nil Registry has no failpoints.
func (k HookKey[T]) Execute(registry *Registry, scope ...ScopeValue) (value T, ok bool) {
	if fp := lookupRegistered[T](registry, k.registryKey(), scope); fp != nil {
		value, ok, _ = fp.execute(context.Background(), &registry.observers, nil, scope)
	}
	return value, ok
}

func lookupRegistered[T any](registry *Registry, key registryKey, scope Scope) *Failpoint[T] {
	if registry == nil {
		return nil
	}
	if fp, ok := registry.lookup(key, scope).(*Failpoint[T]); ok {
		return fp
	}
	return nil
}
