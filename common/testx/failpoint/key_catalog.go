package failpoint

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
)

var (
	keysMu       sync.Mutex
	declaredKeys = map[string]keyInfo{}
)

type keyKind uint8

const (
	kindUnknown keyKind = iota
	kindSwitch
	kindFault
	kindHook
)

type keyInfo struct {
	description string
	kind        keyKind
	noChaos     bool
}

// KeyOption changes how a key is declared.
type KeyOption func(*keyInfo)

// NoChaos declares a key that rules never fire. Use it for a key whose firing is not legal
// behavior of the production code, such as a test's synchronization point. A pattern skips the key
// and a rule that names it is an error; a failpoint that a test registers still fires it.
func NoChaos(info *keyInfo) {
	info.noChaos = true
}

// KeyClass distinguishes keys declared with NoChaos.
type KeyClass uint8

const (
	// KeyClassChaos is the default class for keys declared without NoChaos.
	KeyClassChaos KeyClass = iota
	KeyClassNoChaos
)

func (c KeyClass) String() string {
	if c == KeyClassNoChaos {
		return "NoChaos"
	}
	return "Chaos"
}

// KeyKind distinguishes declared switches from fault keys.
type KeyKind keyKind

const (
	KeyKindSwitch = KeyKind(kindSwitch)
	KeyKindFault  = KeyKind(kindFault)
)

func (k KeyKind) String() string {
	switch k {
	case KeyKindSwitch:
		return "switch"
	case KeyKindFault:
		return "fault"
	default:
		return "unknown"
	}
}

// KeyInfo describes a declared key.
type KeyInfo struct {
	Name        string
	Description string
	Class       KeyClass
	Kind        KeyKind
	// Switch is set for KeyKindSwitch and zero otherwise.
	Switch Switch
	// Fault is set for KeyKindFault and zero otherwise.
	Fault FaultKey
}

// Keys returns the declared keys sorted by name.
func Keys() []KeyInfo {
	keysMu.Lock()
	defer keysMu.Unlock()
	keys := make([]KeyInfo, 0, len(declaredKeys))
	for _, name := range slices.Sorted(maps.Keys(declaredKeys)) {
		info := declaredKeys[name]
		key := KeyInfo{Name: name, Description: info.description, Kind: KeyKind(info.kind)}
		if info.noChaos {
			key.Class = KeyClassNoChaos
		}
		switch info.kind {
		case kindSwitch:
			key.Switch = Switch{keyBase{name: name, description: info.description}}
		case kindFault:
			key.Fault = FaultKey{keyBase{name: name, description: info.description}}
		default:
			continue
		}
		keys = append(keys, key)
	}
	return keys
}

func declare(name, description string, kind keyKind, opts []KeyOption) {
	if name == "" {
		//nolint:forbidigo // an empty key name is a programming error
		panic("failpoint: empty key name")
	}
	if strings.Contains(name, "*") {
		//nolint:forbidigo // a name with a wildcard cannot be named exactly by a rule
		panic(fmt.Sprintf("failpoint: key %q contains \"*\", which a rule reads as a pattern", name))
	}
	if description == "" {
		//nolint:forbidigo // an undocumented key is a programming error
		panic(fmt.Sprintf("failpoint: key %q has no description", name))
	}
	keysMu.Lock()
	defer keysMu.Unlock()
	if _, ok := declaredKeys[name]; ok {
		//nolint:forbidigo // duplicate key is a programming error
		panic(fmt.Sprintf("failpoint: duplicate key %q", name))
	}
	info := keyInfo{description: description, kind: kind}
	for _, opt := range opts {
		opt(&info)
	}
	declaredKeys[name] = info
}
