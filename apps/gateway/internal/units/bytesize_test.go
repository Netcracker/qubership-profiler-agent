package units

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseByteSizeAcceptsEverySuffix(t *testing.T) {
	for in, want := range map[string]ByteSize{
		"0":                   0,
		"4096":                4096,
		"4096B":               4096,
		"1KiB":                1 << 10,
		"64MiB":               64 << 20,
		"10GiB":               10 << 30,
		"2TiB":                2 << 40,
		"  64MiB ":            64 << 20,
		"007KiB":              7 << 10,
		"9223372036854775807": 1<<63 - 1,
		"8388607TiB":          8388607 << 40,
	} {
		got, err := ParseByteSize(in)
		require.NoError(t, err, in)
		assert.Equal(t, want, got, in)
	}
}

func TestParseByteSizeRejectsAmbiguousSuffixes(t *testing.T) {
	for in, want := range map[string]string{
		"64K":  `size "64K" is ambiguous: write 64KiB`,
		"64m":  `size "64m" is ambiguous: write 64MiB`,
		"64G":  `size "64G" is ambiguous: write 64GiB`,
		"64t":  `size "64t" is ambiguous: write 64TiB`,
		"64KB": `size "64KB" is ambiguous: write 64KiB`,
		"64mb": `size "64mb" is ambiguous: write 64MiB`,
		"64Gb": `size "64Gb" is ambiguous: write 64GiB`,
		"64TB": `size "64TB" is ambiguous: write 64TiB`,
	} {
		_, err := ParseByteSize(in)
		assert.EqualError(t, err, want, in)
	}
}

func TestParseByteSizeRejectsMiscasedIECSuffixes(t *testing.T) {
	for in, want := range map[string]string{
		"64kib": `invalid size "64kib": write 64KiB`,
		"64MIB": `invalid size "64MIB": write 64MiB`,
		"64Gib": `invalid size "64Gib": write 64GiB`,
		"64tiB": `invalid size "64tiB": write 64TiB`,
	} {
		_, err := ParseByteSize(in)
		assert.EqualError(t, err, want, in)
	}
}

func TestParseByteSizeRejectsOtherForms(t *testing.T) {
	for _, in := range []string{"", "MiB", "-1", "+1", "1e6", "1E6", "1.5GiB", "64 MiB", "64b", "64PiB", "0x10"} {
		_, err := ParseByteSize(in)
		assert.EqualError(t, err, `invalid size "`+in+`": write a non-negative integer, optionally followed by B, KiB, MiB, GiB, or TiB`, in)
	}
}

func TestParseByteSizeRejectsOverflow(t *testing.T) {
	for _, in := range []string{"9223372036854775808", "8388608TiB", "9007199254740992KiB"} {
		_, err := ParseByteSize(in)
		assert.EqualError(t, err, `invalid size "`+in+`": overflows int64`, in)
	}
}

func TestByteSizeStringPrintsTheLargestExactUnit(t *testing.T) {
	for in, want := range map[ByteSize]string{
		0:          "0B",
		1:          "1B",
		1023:       "1023B",
		1 << 10:    "1KiB",
		1536:       "1536B",
		3 << 19:    "1536KiB",
		64 << 20:   "64MiB",
		10 << 30:   "10GiB",
		2 << 40:    "2TiB",
		1024 << 40: "1024TiB",
		1<<63 - 1:  "9223372036854775807B",
	} {
		assert.Equal(t, want, in.String())
		back, err := ParseByteSize(want)
		require.NoError(t, err)
		assert.Equal(t, in, back)
	}
}

func TestUnmarshalTextSetsTheValueOnlyOnSuccess(t *testing.T) {
	b := ByteSize(1)
	require.NoError(t, b.UnmarshalText([]byte("2KiB")))
	assert.Equal(t, ByteSize(2048), b)
	require.Error(t, b.UnmarshalText([]byte("2KB")))
	assert.Equal(t, ByteSize(2048), b)
}
