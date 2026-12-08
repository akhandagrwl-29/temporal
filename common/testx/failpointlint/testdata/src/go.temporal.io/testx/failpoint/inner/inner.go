package inner

import "go.temporal.io/testx/failpoint"

var key failpoint.Switch
var hook = failpoint.NewHookKey[int]("inner") // want `only testhooks may use HookKey`

func unguardedInsideFailpointPackage(r *failpoint.Registry) bool {
	return key.Trip(r)
}
