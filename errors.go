package glaciate

import (
	"fmt"

	"github.com/nicksnyder/go-i18n/v2/i18n"
)

// ShardLengthError reports an incomplete encoded shard, including its telomeres.
type ShardLengthError struct {
	Actual   int
	Expected int
}

func (e *ShardLengthError) Error() string {
	return fmt.Sprintf("shard length = %d bytes, want %d", e.Actual, e.Expected)
}

func (e *ShardLengthError) LocalizeWith(localizer *i18n.Localizer) (string, error) {
	return localizer.Localize(&i18n.LocalizeConfig{
		DefaultMessage: &i18n.Message{
			ID:    "ShardLengthError",
			Other: "shard length = {{.Actual}} bytes, want {{.Expected}}",
		},
		TemplateData: e,
	})
}

// ShardChecksumError reports a shard whose computed CRC32C differs from its stored checksum.
type ShardChecksumError struct {
	BatchSerial uint64
	ShardSerial uint8
	Actual      uint32
	Expected    uint32
}

func (e *ShardChecksumError) Error() string {
	return fmt.Sprintf("batch %d shard %d checksum = %08x, want %08x", e.BatchSerial, e.ShardSerial, e.Actual, e.Expected)
}

func (e *ShardChecksumError) LocalizeWith(localizer *i18n.Localizer) (string, error) {
	return localizer.Localize(&i18n.LocalizeConfig{
		DefaultMessage: &i18n.Message{
			ID:    "ShardChecksumError",
			Other: "batch {{.BatchSerial}} shard {{.ShardSerial}} checksum = {{printf \"%08x\" .Actual}}, want {{printf \"%08x\" .Expected}}",
		},
		TemplateData: e,
	})
}
