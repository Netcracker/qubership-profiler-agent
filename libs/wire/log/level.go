package log

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
)

type (
	// Level is the severity of a log record.
	Level string
)

const (
	ERROR   = Level("ERROR")
	WARNING = Level("WARNING")
	INFO    = Level("INFO")
	DEBUG   = Level("DEBUG")
	TRACE   = Level("TRACE")
	EXTRA   = Level("extra")
)

// levels lists the recognized levels from least to most verbose; index + 1 is
// a level's verbosity rank, and 0 marks an unrecognized level.
var levels = [...]Level{ERROR, WARNING, INFO, DEBUG, TRACE, EXTRA}

// defaultLevel holds the 1-based verbosity rank of the process default level.
var defaultLevel atomic.Int32

func init() {
	defaultLevel.Store(verbosity(INFO))
}

// SetDefaultLevel sets the fallback level that [GetLevel] returns when ctx is
// nil or carries no recognized level, and returns the previous default. An
// unrecognized level resets the default to [INFO]. Safe for concurrent use.
func SetDefaultLevel(l Level) Level {
	r := verbosity(l)
	if r == 0 {
		r = verbosity(INFO)
	}
	return levels[defaultLevel.Swap(r)-1]
}

func getDefaultLevel() Level {
	return levels[defaultLevel.Load()-1]
}

func mapStringToLevel(logLevel string) (Level, error) {
	switch strings.ToLower(logLevel) {
	case "trace":
		return TRACE, nil
	case "debug":
		return DEBUG, nil
	case "info":
		return INFO, nil
	case "warning", "warn":
		return WARNING, nil
	case "error", "off":
		return ERROR, nil
	case "":
		return INFO, nil
	default:
		return INFO, fmt.Errorf("unknown log level: %s", logLevel)
	}
}

// GetLevel returns the level stored in ctx by [SetLevel], or the process
// default level (initially [INFO], configurable with [SetDefaultLevel]) when
// ctx is nil or carries no recognized level.
func GetLevel(ctx context.Context) Level {
	if ctx != nil {
		if l, ok := ctx.Value(LevelKey).(Level); ok && verbosity(l) > 0 {
			return l
		}
	}
	return getDefaultLevel()
}

// verbosity returns the 1-based verbosity rank of l in [levels], or 0 when l
// is unrecognized.
func verbosity(l Level) int32 {
	for i, known := range levels {
		if known == l {
			return int32(i + 1)
		}
	}
	return 0
}

// enabled reports whether ctx prints a record at level l. It returns true when
// l is recognized and [GetLevel] returns a level at least as verbose as l. In a
// process that leaves the default level at [INFO], a context with no level
// prints ERROR, WARNING, and INFO records and suppresses DEBUG and more verbose
// records; after [SetDefaultLevel], such a context uses that default instead.
func enabled(ctx context.Context, l Level) bool {
	want := verbosity(l)
	return want > 0 && verbosity(GetLevel(ctx)) >= want
}
