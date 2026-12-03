package engine

import (
	"fmt"
	"strconv"
)

// ParseRunID parses a positive integer run id. ErrBadRunID on malformed input.
func ParseRunID(arg string) (int64, error) {
	runID, err := strconv.ParseInt(arg, 10, 64)
	if err != nil || runID < 1 {
		return 0, fmt.Errorf("%w %q", ErrBadRunID, arg)
	}
	return runID, nil
}
