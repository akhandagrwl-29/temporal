package a

import (
	"testing"

	"go.temporal.io/testx/failpoint"
)

func TestUnguardedInTest(t *testing.T) {
	var r *failpoint.Registry
	sw.Trip(r)
}

func TestHookKeyInTest(t *testing.T) {
	var key failpoint.HookKey[int] = failpoint.NewHookKey[int]("test")
	key.Execute(nil)
}
