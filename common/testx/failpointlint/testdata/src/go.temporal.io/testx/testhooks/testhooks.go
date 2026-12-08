package testhooks

import "go.temporal.io/testx/failpoint"

var key failpoint.HookKey[int] = failpoint.NewHookKey[int]("testhooks")

func execute(r *failpoint.Registry) {
	if r != nil {
		key.Execute(r)
	}
}
