package faultinjection

import (
	"context"
	"fmt"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
)

type afterExecutionError struct {
	err error
}

// AfterExecution marks an error to be injected only if the persistence method succeeds.
func AfterExecution(err error) error {
	if err == nil {
		return nil
	}
	return &afterExecutionError{err: err}
}

func (e *afterExecutionError) Error() string {
	return e.err.Error()
}

func (e *afterExecutionError) Unwrap() error {
	return e.err
}

// RuleErrors returns a fresh catalog using the error names from the YAML faultInjection config.
func RuleErrors() map[string]error {
	names := [...]string{"ShardOwnershipLost", "DeadlineExceeded", "Timeout", "ExecuteAndTimeout", "ResourceExhausted", "Unavailable"}
	catalog := make(map[string]error, len(names))
	for _, name := range names {
		catalog[name] = namedError(name, "fault injection error injected by a failpoint rule")
	}
	return catalog
}

func namedError(errName, header string) error {
	switch errName {
	case "ShardOwnershipLost":
		return &persistence.ShardOwnershipLostError{Msg: fmt.Sprintf("%s: persistence.ShardOwnershipLostError", header)}
	case "DeadlineExceeded":
		// Real persistence store never returns context.DeadlineExceeded error. It returns persistence.TimeoutError instead.
		// Therefor "DeadlineExceeded" shouldn't be used with fault injection. Use "Timeout" instead.
		return fmt.Errorf("%s: %w", header, context.DeadlineExceeded)
	case "Timeout":
		return &persistence.TimeoutError{Msg: fmt.Sprintf("%s: persistence.TimeoutError", header)}
	case "ExecuteAndTimeout":
		// Special error which emulates case, when caller got a Timeout error,
		// but operation actually reached persistence and was executed successfully.
		return AfterExecution(namedError("Timeout", header))
	case "ResourceExhausted":
		return &serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
			Message: fmt.Sprintf("%s: serviceerror.ResourceExhausted", header),
		}
	case "Unavailable":
		return serviceerror.NewUnavailablef("%s: serviceerror.Unavailable", header)
	default:
		return nil
	}
}
