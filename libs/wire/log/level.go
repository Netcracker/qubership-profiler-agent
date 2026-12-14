package log

import (
	"context"
	"fmt"
	"strings"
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

var (
	defaultLevel = INFO
)

func mapStringToLevel(logLevel string) (Level, error) {
	switch strings.ToLower(logLevel) {
	case "trace":
		return TRACE, nil
	case "debug":
		return DEBUG, nil
	case "info":
		return INFO, nil
	case "warning":
		return WARNING, nil
	case "warn":
		return WARNING, nil
	case "error":
		return ERROR, nil
	case "off":
		return ERROR, nil
	case "":
		return defaultLevel, nil
	default:
		return defaultLevel, fmt.Errorf("unknown log level: %s", logLevel)
	}
}

func GetLevel(ctx context.Context) Level {
	if ctx == nil {
		return INFO
	}

	switch ctx.Value(LevelKey) {
	case ERROR:
		return ERROR
	case WARNING:
		return WARNING
	case INFO:
		return INFO
	case DEBUG:
		return DEBUG
	case TRACE:
		return TRACE
	case EXTRA:
		return EXTRA
	default:
		return defaultLevel
	}
}
