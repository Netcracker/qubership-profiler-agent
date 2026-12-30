package log

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

var (
	baseCtx = context.Background()
)

func init() {
	isTest = true
}

func TestLevels(t *testing.T) {
	assert.Equalf(t, INFO, GetLevel(baseCtx), "invalid default level")

	ctx := SetLevel(baseCtx, DEBUG)
	assert.Equalf(t, DEBUG, GetLevel(ctx), "invalid level")

	ctx = SetLevel(baseCtx, EXTRA)
	assert.Equalf(t, EXTRA, GetLevel(ctx), "invalid level")

	ctx, err := SetLevelString(baseCtx, "ERROR")
	assert.Nil(t, err)
	assert.Equalf(t, ERROR, GetLevel(ctx), "invalid level")

	ctx, err = SetLevelString(baseCtx, "off")
	assert.Nil(t, err)
	assert.Equalf(t, ERROR, GetLevel(ctx), "invalid level")

	ctx, err = SetLevelString(baseCtx, "warnING")
	assert.Nil(t, err)
	assert.Equalf(t, WARNING, GetLevel(ctx), "invalid level")

	ctx, err = SetLevelString(baseCtx, "WARN")
	assert.Nil(t, err)
	assert.Equalf(t, WARNING, GetLevel(ctx), "invalid level")

	ctx, err = SetLevelString(baseCtx, "info")
	assert.Nil(t, err)
	assert.Equalf(t, INFO, GetLevel(ctx), "invalid level")

	ctx, err = SetLevelString(baseCtx, "")
	assert.Nil(t, err)
	assert.Equalf(t, INFO, GetLevel(ctx), "invalid level")

	ctx, err = SetLevelString(baseCtx, "debuG")
	assert.Nil(t, err)
	assert.Equalf(t, DEBUG, GetLevel(ctx), "invalid level")

	ctx, err = SetLevelString(baseCtx, "trace")
	assert.Nil(t, err)
	assert.Equalf(t, TRACE, GetLevel(ctx), "invalid level")

	ctx, err = SetLevelString(baseCtx, "extra")
	assert.Errorf(t, err, "unknown log level: extra")
	assert.Equalf(t, INFO, GetLevel(ctx), "invalid level")
}

func TestError(t *testing.T) {
	assert.True(t, IsErrorEnabled(baseCtx))
	s := CaptureAsString(func() {
		Error(baseCtx, nil, "asdasdas")
	})
	assert.Equalf(t, "[2006-01-02T01:02:03.004] [ERROR] [request_id=-] [tenant_id=--] [thread=-] [class=log/log_test.go:12] asdasdas\n", s, "should not be error messages")

	ctx := SetLevel(baseCtx, ERROR)
	s = CaptureAsString(func() {
		Error(ctx, nil, "asdasdas")
	})
	assert.Equalf(t, "[2006-01-02T01:02:03.004] [ERROR] [request_id=-] [tenant_id=--] [thread=-] [class=log/log_test.go:12] asdasdas\n", s, "invalid messages")

	err := fmt.Errorf("test error")
	s = CaptureAsString(func() {
		Error(ctx, err, "asdasdas")
	})
	assert.Equalf(t, "[2006-01-02T01:02:03.004] [ERROR] [request_id=-] [tenant_id=--] [thread=-] [class=log/log_test.go:12] asdasdas: test error\n", s, "invalid messages")

	s = CaptureAsString(func() {
		ErrorWithoutCtx("error message")
	})
	assert.Equalf(t, "[2006-01-02T01:02:03.004] [ERROR] [request_id=-] [tenant_id=--] [thread=-] [class=log/log.go:12] error message\n", s, "invalid messages")

	s = CaptureAsString(func() {
		Error(nil, nil, "asdasdas")
	})
	assert.Equalf(t, "[2006-01-02T01:02:03.004] [ERROR] [request_id=-] [tenant_id=--] [thread=-] [class=log/log_test.go:12] asdasdas\n", s, "invalid messages")
	assert.True(t, IsErrorEnabled(nil))

	ctx = SetLevel(baseCtx, WARNING)
	assert.True(t, IsErrorEnabled(ctx))
	s = CaptureAsString(func() {
		Error(ctx, nil, "asdasdas")
	})
	assert.Equalf(t, "[2006-01-02T01:02:03.004] [ERROR] [request_id=-] [tenant_id=--] [thread=-] [class=log/log_test.go:12] asdasdas\n", s, "a warning level prints errors")
}

func TestWarning(t *testing.T) {
	assert.True(t, IsWarningEnabled(baseCtx))
	s := CaptureAsString(func() {
		Warning(baseCtx, "asdasdas")
	})
	assert.Equalf(t, "[2006-01-02T01:02:03.004] [WARNING] [request_id=-] [tenant_id=--] [thread=-] [class=log/log_test.go:12] asdasdas\n", s, "invalid messages")

	ctx := SetLevel(baseCtx, DEBUG)
	assert.True(t, IsWarningEnabled(ctx))
	s = CaptureAsString(func() {
		Warning(ctx, "asdasdas got %d words with prefix %s ", 123, "data")
	})
	assert.Equalf(t, "[2006-01-02T01:02:03.004] [WARNING] [request_id=-] [tenant_id=--] [thread=-] [class=log/log_test.go:12] asdasdas got 123 words with prefix data \n", s, "invalid messages")

	ctx = SetLevel(baseCtx, WARNING)
	assert.True(t, IsWarningEnabled(ctx))
	s = CaptureAsString(func() {
		Warning(ctx, "asdasdas")
	})
	assert.Equalf(t, "[2006-01-02T01:02:03.004] [WARNING] [request_id=-] [tenant_id=--] [thread=-] [class=log/log_test.go:12] asdasdas\n", s, "invalid messages")

	ctx = SetLevel(baseCtx, ERROR)
	assert.False(t, IsWarningEnabled(ctx))
	s = CaptureAsString(func() {
		Warning(ctx, "asdasdas")
	})
	assert.Equalf(t, "", s, "invalid messages")
	assert.True(t, IsWarningEnabled(nil))
}

func TestInfo(t *testing.T) {
	assert.True(t, IsInfoEnabled(baseCtx))
	s := CaptureAsString(func() {
		Info(baseCtx, "asdasdas")
	})
	assert.Equalf(t, "[2006-01-02T01:02:03.004] [INFO] [request_id=-] [tenant_id=--] [thread=-] [class=log/log_test.go:12] asdasdas\n", s, "invalid messages")

	ctx := SetLevel(baseCtx, DEBUG)
	s = CaptureAsString(func() {
		Info(ctx, "asdasdas got %d words with prefix %s ", 123, "data")
	})
	assert.Equalf(t, "[2006-01-02T01:02:03.004] [INFO] [request_id=-] [tenant_id=--] [thread=-] [class=log/log_test.go:12] asdasdas got 123 words with prefix data \n", s, "invalid messages")

	ctx = SetLevel(baseCtx, WARNING)
	s = CaptureAsString(func() {
		Info(ctx, "asdasdas")
	})
	assert.Equalf(t, "", s, "invalid messages")
	assert.True(t, IsInfoEnabled(nil))
}

func TestDebug(t *testing.T) {
	assert.False(t, IsDebugEnabled(baseCtx))
	s := CaptureAsString(func() {
		Debug(baseCtx, "asdasdas")
	})
	assert.Equalf(t, "", s, "should not be error messages")

	ctx := SetLevel(baseCtx, DEBUG)
	s = CaptureAsString(func() {
		Debug(ctx, "asdasdas got %d words with prefix %s ", 123, "data")
	})
	assert.Equalf(t, "[2006-01-02T01:02:03.004] [DEBUG] [request_id=-] [tenant_id=--] [thread=-] [class=log/log_test.go:12] asdasdas got 123 words with prefix data \n", s, "invalid messages")

	ctx = SetLevel(baseCtx, INFO)
	s = CaptureAsString(func() {
		Debug(ctx, "asdasdas")
	})
	assert.Equalf(t, "", s, "invalid messages")

	ctx = SetLevel(baseCtx, WARNING)
	s = CaptureAsString(func() {
		Debug(ctx, "asdasdas")
	})
	assert.Equalf(t, "", s, "invalid messages")
	assert.False(t, IsDebugEnabled(nil))
}

func TestTrace(t *testing.T) {
	assert.False(t, IsTraceEnabled(baseCtx))
	s := CaptureAsString(func() {
		Trace(baseCtx, "asdasdas")
	})
	assert.Equalf(t, "", s, "should not be error messages")

	ctx := SetLevel(baseCtx, TRACE)
	s = CaptureAsString(func() {
		Trace(ctx, "asdasdas got %d words with prefix %s ", 123, "data")
	})
	assert.Equalf(t, "[2006-01-02T01:02:03.004] [TRACE] [request_id=-] [tenant_id=--] [thread=-] [class=log/log_test.go:12] asdasdas got 123 words with prefix data \n", s, "invalid messages")

	ctx = SetLevel(baseCtx, DEBUG)
	s = CaptureAsString(func() {
		Trace(ctx, "asdasdas")
	})
	assert.Equalf(t, "", s, "invalid messages")

	ctx = SetLevel(baseCtx, INFO)
	s = CaptureAsString(func() {
		Trace(ctx, "asdasdas")
	})
	assert.Equalf(t, "", s, "invalid messages")

	ctx = SetLevel(baseCtx, WARNING)
	s = CaptureAsString(func() {
		Trace(ctx, "asdasdas")
	})
	assert.Equalf(t, "", s, "invalid messages")
	assert.False(t, IsTraceEnabled(nil))
}

func TestExtraTrace(t *testing.T) {
	assert.False(t, IsExtraTraceEnabled(baseCtx))
	s := CaptureAsString(func() {
		ExtraTrace(baseCtx, "asdasdas")
	})
	assert.Equalf(t, "", s, "should not be error messages")

	ctx := SetLevel(baseCtx, EXTRA)
	s = CaptureAsString(func() {
		ExtraTrace(ctx, "asdasdas got %d words with prefix %s ", 123, "data")
	})
	assert.Equalf(t, "[2006-01-02T01:02:03.004] [extra] [request_id=-] [tenant_id=--] [thread=-] [class=log/log_test.go:12] asdasdas got 123 words with prefix data \n", s, "invalid messages")

	ctx = SetLevel(baseCtx, TRACE)
	s = CaptureAsString(func() {
		ExtraTrace(ctx, "asdasdas")
	})
	assert.Equalf(t, "", s, "invalid messages")

	ctx = SetLevel(baseCtx, DEBUG)
	s = CaptureAsString(func() {
		ExtraTrace(ctx, "asdasdas")
	})
	assert.Equalf(t, "", s, "invalid messages")

	ctx = SetLevel(baseCtx, INFO)
	s = CaptureAsString(func() {
		ExtraTrace(ctx, "asdasdas")
	})
	assert.Equalf(t, "", s, "invalid messages")

	ctx = SetLevel(baseCtx, WARNING)
	s = CaptureAsString(func() {
		ExtraTrace(ctx, "asdasdas")
	})
	assert.Equalf(t, "", s, "invalid messages")
	assert.False(t, IsExtraTraceEnabled(nil))
}

// Unset, nil, wrong-typed, and unrecognized LevelKey values fall back to the
// process default level (INFO here).
func TestContextPrintsItsOwnAndLessVerboseLevels(t *testing.T) {
	predicates := []struct {
		level     Level
		isEnabled func(context.Context) bool
	}{
		{ERROR, IsErrorEnabled},
		{WARNING, IsWarningEnabled},
		{INFO, IsInfoEnabled},
		{DEBUG, IsDebugEnabled},
		{TRACE, IsTraceEnabled},
		{EXTRA, IsExtraTraceEnabled},
	}
	contexts := []struct {
		name string
		ctx  context.Context
		// want is indexed like predicates: ERROR, WARNING, INFO, DEBUG, TRACE, extra.
		want [6]bool
	}{
		{"ERROR", SetLevel(baseCtx, ERROR), [6]bool{true, false, false, false, false, false}},
		{"WARNING", SetLevel(baseCtx, WARNING), [6]bool{true, true, false, false, false, false}},
		{"INFO", SetLevel(baseCtx, INFO), [6]bool{true, true, true, false, false, false}},
		{"DEBUG", SetLevel(baseCtx, DEBUG), [6]bool{true, true, true, true, false, false}},
		{"TRACE", SetLevel(baseCtx, TRACE), [6]bool{true, true, true, true, true, false}},
		{"extra", SetLevel(baseCtx, EXTRA), [6]bool{true, true, true, true, true, true}},
		{"no level", baseCtx, [6]bool{true, true, true, false, false, false}},
		{"nil", nil, [6]bool{true, true, true, false, false, false}},
		{"string DEBUG", context.WithValue(baseCtx, LevelKey, "DEBUG"), [6]bool{true, true, true, false, false, false}},
		{"unknown level debug", SetLevel(baseCtx, "debug"), [6]bool{true, true, true, false, false, false}},
		{"empty level", SetLevel(baseCtx, ""), [6]bool{true, true, true, false, false, false}},
	}
	for _, c := range contexts {
		for i, p := range predicates {
			t.Run(c.name+" context, "+string(p.level)+" record", func(t *testing.T) {
				assert.Equal(t, c.want[i], p.isEnabled(c.ctx), "%s record enabled for %s context", p.level, c.name)
				assert.Equal(t, c.want[i], Stdout.Enabled(c.ctx, p.level), "Stdout.Enabled(%s) for %s context", p.level, c.name)
			})
		}
	}
}

func TestStdoutEnabledRejectsUnrecognizedRecordLevel(t *testing.T) {
	extraCtx := SetLevel(baseCtx, EXTRA)
	assert.True(t, Stdout.Enabled(extraCtx, EXTRA), "Stdout.Enabled(EXTRA, EXTRA)")
	assert.False(t, Stdout.Enabled(extraCtx, Level("unknown")), "Stdout.Enabled(EXTRA, unknown)")
	assert.False(t, Stdout.Enabled(extraCtx, Level("")), "Stdout.Enabled(EXTRA, empty)")
}

func TestSetDefaultLevelControlsContextsWithoutLevel(t *testing.T) {
	prev := SetDefaultLevel(ERROR)
	t.Cleanup(func() { SetDefaultLevel(prev) })

	assert.Equal(t, INFO, prev, "initial default level")
	assert.Equal(t, ERROR, GetLevel(baseCtx), "background context inherits ERROR default")
	assert.Equal(t, ERROR, GetLevel(nil), "nil context inherits ERROR default")
	assert.Equal(t, ERROR, GetLevel(SetLevel(baseCtx, "debug")), "unrecognized level falls back to ERROR default")
	assert.Equal(t, ERROR, GetLevel(SetLevel(baseCtx, "")), "empty level falls back to ERROR default")

	assert.False(t, IsWarningEnabled(baseCtx), "Warning disabled at ERROR default")
	assert.False(t, Stdout.Enabled(baseCtx, WARNING), "Stdout.Enabled(WARNING) at ERROR default")
	assert.True(t, Stdout.Enabled(baseCtx, ERROR), "Stdout.Enabled(ERROR) at ERROR default")
	assert.Equal(t, "", CaptureAsString(func() { Warning(baseCtx, "dropped") }, true), "Warning suppressed at ERROR default")
	assert.Equal(t, "", CaptureAsString(func() { Info(baseCtx, "started") }, true), "Info suppressed at ERROR default")
	assert.NotEmpty(t, CaptureAsString(func() { Error(baseCtx, nil, "failed") }, true), "Error prints at ERROR default")

	// An explicit level on a context overrides the process default.
	warnCtx := SetLevel(baseCtx, WARNING)
	assert.True(t, IsWarningEnabled(warnCtx), "explicit WARNING overrides ERROR default")
	assert.NotEmpty(t, CaptureAsString(func() { Warning(warnCtx, "shown") }, true), "Warning prints with explicit WARNING")

	// SetLevelString stays pure and parses empty or invalid strings to INFO
	// regardless of the process default.
	emptyCtx, err := SetLevelString(baseCtx, "")
	assert.NoError(t, err)
	assert.Equal(t, INFO, GetLevel(emptyCtx), "SetLevelString empty parses to INFO")
	badCtx, err := SetLevelString(baseCtx, "bogus")
	assert.Error(t, err)
	assert.Equal(t, INFO, GetLevel(badCtx), "SetLevelString invalid parses to INFO")
	assert.Equal(t, ERROR, GetLevel(baseCtx), "SetLevelString does not change process default")

	// Widening the process default enables Debug on bare contexts while an
	// explicit stricter context still suppresses it.
	assert.Equal(t, ERROR, SetDefaultLevel(DEBUG))
	assert.True(t, IsDebugEnabled(baseCtx), "Debug enabled at DEBUG default")
	assert.True(t, Stdout.Enabled(baseCtx, DEBUG), "Stdout.Enabled(DEBUG) at DEBUG default")
	assert.NotEmpty(t, CaptureAsString(func() { Debug(baseCtx, "details") }, true), "Debug prints at DEBUG default")
	assert.False(t, IsDebugEnabled(SetLevel(baseCtx, ERROR)), "explicit ERROR overrides DEBUG default")

	// Unrecognized values reset the process default to INFO.
	assert.Equal(t, DEBUG, SetDefaultLevel(Level("debug")))
	assert.Equal(t, INFO, GetLevel(baseCtx), "unrecognized SetDefaultLevel resets to INFO")
	assert.Equal(t, INFO, SetDefaultLevel(ERROR))
	assert.Equal(t, ERROR, SetDefaultLevel(Level("")))
	assert.Equal(t, INFO, GetLevel(baseCtx), "empty SetDefaultLevel resets to INFO")
}

func TestSetDefaultLevelConcurrentReadsAndWrites(t *testing.T) {
	prev := SetDefaultLevel(INFO)
	t.Cleanup(func() { SetDefaultLevel(prev) })

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 1000 {
			SetDefaultLevel(ERROR)
			SetDefaultLevel(DEBUG)
			SetDefaultLevel(INFO)
		}
	}()
	go func() {
		defer wg.Done()
		for range 1000 {
			l := GetLevel(baseCtx)
			assert.Positive(t, verbosity(l), "GetLevel always returns a recognized level")
			_ = IsWarningEnabled(baseCtx)
			_ = Stdout.Enabled(baseCtx, INFO)
		}
	}()
	wg.Wait()
}
