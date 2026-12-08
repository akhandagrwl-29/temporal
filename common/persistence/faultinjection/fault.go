package faultinjection

import (
	"errors"
	"fmt"
)

type (
	fault struct {
		err error
		// execOp indicates whether the operation should be executed before returning the error.
		execOp bool
		// How often this fault should be injected. 0.0 means never, 1.0 means always.
		rate float64
	}
)

func newFaultFromError(err error, rate float64) fault {
	if afterExecution, ok := errors.AsType[*afterExecutionError](err); ok {
		return fault{err: afterExecution.Unwrap(), execOp: true, rate: rate}
	}
	return fault{
		err:  err,
		rate: rate,
	}
}

// newFault returns an error based on the provided name. If the name is not recognized, then this method will
// panic.
func newFault(errName string, errRate float64, methodName string) fault {
	header := fmt.Sprintf("fault injection error at %s with %.2f rate", methodName, errRate)
	err := namedError(errName, header)
	if err == nil {
		//nolint:forbidigo // a configuration error
		panic(fmt.Sprintf("unsupported error type: %v", errName))
	}
	return newFaultFromError(err, errRate)
}

func (f *fault) inject(op func() error) error {
	if f == nil {
		return op()
	}
	if f.execOp {
		err := op()
		if err != nil {
			return err
		}
	}
	return f.err
}
