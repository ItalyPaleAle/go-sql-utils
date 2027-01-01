package instrument

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
)

// queryError stands in for an error whose text may contain query parameter values
// It deliberately doesn't wrap the original error, so log handlers and span processors can't reach the original text
type queryError struct {
	message string
}

func (e *queryError) Error() string {
	return e.message
}

// sqlStateError is implemented by errors that carry a SQLSTATE code, such as *pgconn.PgError
type sqlStateError interface {
	error
	SQLState() string
}

// codeError is implemented by errors that carry a numeric result code, such as *sqlite.Error
type codeError interface {
	error
	Code() int
}

// QueryError returns the representation of err that is safe to record for an operation that carries query parameters
// Drivers and database servers can quote parameter values in error messages, so unless IncludeParameters is enabled the message is replaced with the error's code or type
func (i *Instrumentation) QueryError(err error) error {
	if err == nil || i.includeParameters {
		return err
	}

	// Avoid describing an error that was already replaced
	replaced, ok := errors.AsType[*queryError](err)
	if ok {
		return replaced
	}

	return &queryError{
		message: describeError(err),
	}
}

// describeError describes err using only information that cannot originate from query parameters
func describeError(err error) string {
	// Codes identify the failure without including any value
	stateErr, ok := errors.AsType[sqlStateError](err)
	if ok {
		return fmt.Sprintf("%T (SQLSTATE %s)", stateErr, stateErr.SQLState())
	}
	codeErr, ok := errors.AsType[codeError](err)
	if ok {
		return fmt.Sprintf("%T (code %d)", codeErr, codeErr.Code())
	}

	// These errors have a fixed text, which is more useful than their type
	for _, known := range []error{context.Canceled, context.DeadlineExceeded, driver.ErrBadConn} {
		if errors.Is(err, known) {
			return known.Error()
		}
	}

	return errorType(err) + " (message omitted because it may contain query parameters)"
}

// errorType returns the name of the type of err
func errorType(err error) string {
	// Joined errors are described by the first one, since the type used by errors.Join says nothing about the failure
	joined, ok := err.(interface{ Unwrap() []error }) //nolint:errorlint // Only the outermost error matters here
	if ok {
		errs := joined.Unwrap()
		if len(errs) > 0 {
			return errorType(errs[0])
		}
	}

	return fmt.Sprintf("%T", err)
}
