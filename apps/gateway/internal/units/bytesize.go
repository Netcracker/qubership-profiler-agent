// Package units holds the config value types the Collector's decoder does not
// provide.
package units

import (
	"fmt"
	"strconv"
	"strings"
)

// ByteSize is a size in bytes. Its text form is a non-negative decimal
// integer, optionally followed by B, KiB, MiB, GiB, or TiB in exactly that
// case. Spaces around the value are trimmed. SI and one-letter suffixes are
// rejected in any case, because profiler-backend reads MB as a power of 1024
// and diagtools reads M as a power of 1000.
type ByteSize int64

var suffixes = []struct {
	name   string
	factor int64
}{{"TiB", 1 << 40}, {"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"B", 1}}

// UnmarshalText parses a size such as "10GiB", "64MiB", or "4096".
func (b *ByteSize) UnmarshalText(text []byte) error {
	v, err := ParseByteSize(string(text))
	if err != nil {
		return err
	}
	*b = v
	return nil
}

// ParseByteSize parses a size such as "10GiB", "64MiB", or "4096".
func ParseByteSize(s string) (ByteSize, error) {
	s = strings.TrimSpace(s)
	i := strings.IndexFunc(s, func(r rune) bool { return r < '0' || r > '9' })
	if i < 0 {
		i = len(s)
	}
	number, unit := s[:i], s[i:]
	if number == "" {
		return 0, invalid(s)
	}
	factor := int64(1)
	if unit != "" {
		factor = 0
		for _, u := range suffixes {
			if unit == u.name {
				factor = u.factor
			}
		}
		if factor == 0 {
			return 0, suffixError(s, number, unit)
		}
	}
	n, err := strconv.ParseInt(number, 10, 64)
	if err != nil || n > (1<<63-1)/factor {
		return 0, fmt.Errorf("invalid size %q: overflows int64", s)
	}
	return ByteSize(n * factor), nil
}

// suffixError explains why unit is not a size suffix. SI and one-letter
// suffixes are ambiguous; an IEC suffix in the wrong case is a typo.
func suffixError(s, number, unit string) error {
	u := strings.ToUpper(unit)
	if strings.Contains("KMGT", u[:1]) {
		iec := number + u[:1] + "iB"
		switch u[1:] {
		case "", "B":
			return fmt.Errorf("size %q is ambiguous: write %s", s, iec)
		case "IB":
			return fmt.Errorf("invalid size %q: write %s", s, iec)
		}
	}
	return invalid(s)
}

func invalid(s string) error {
	return fmt.Errorf("invalid size %q: write a non-negative integer, optionally followed by B, KiB, MiB, GiB, or TiB", s)
}

// String formats the size in the largest binary unit that divides it exactly.
func (b ByteSize) String() string {
	for _, u := range suffixes {
		if b != 0 && int64(b)%u.factor == 0 {
			return strconv.FormatInt(int64(b)/u.factor, 10) + u.name
		}
	}
	return "0B"
}
