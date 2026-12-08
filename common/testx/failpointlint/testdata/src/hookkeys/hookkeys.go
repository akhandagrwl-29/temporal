package hookkeys

import fp "go.temporal.io/testx/failpoint"

type hook = fp.HookKey[int] // want `only testhooks may use HookKey`

var newHook = fp.NewHookKey[int] // want `only testhooks may use HookKey`

func execute(r *fp.Registry) {
	key := fp.NewHookKey[int]("hook") // want `only testhooks may use HookKey`
	if r != nil {
		key.Execute(r) // want `only testhooks may use HookKey`
	}
	_ = (*hook).Execute // want `only testhooks may use HookKey`
}

type HookKey struct{}

func NewHookKey() HookKey { return HookKey{} }
