//go:build !test_dep

package testhooks

import "go.temporal.io/testx/failpoint"

type keyID = int64

// Key identifies a hook with value type T and scope type S.
type Key[T any, S any] struct {
	id keyID
}

func NewTestHooksOn(_ *failpoint.Registry) TestHooks { return TestHooks{} }

func (TestHooks) Registry() *failpoint.Registry { return nil }
