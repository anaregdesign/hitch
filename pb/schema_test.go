package pb_test

import (
	"io/fs"
	"os"
	"path"
	"strings"
	"testing"

	_ "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

func TestConsecutiveFieldNumbers(t *testing.T) {
	// Start from the source tree so a new package cannot silently miss this check.
	err := fs.WalkDir(os.DirFS("proto"), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || path.Ext(name) != ".proto" {
			return err
		}
		file, err := protoregistry.GlobalFiles.FindFileByPath(name)
		if err != nil {
			t.Errorf("%s: import its generated Go package in the contract tests: %v", name, err)
			return nil
		}
		checkFieldNumbers(t, file.Messages())
		checkEnumNumbers(t, file.Enums())
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func checkFieldNumbers(t *testing.T, messages protoreflect.MessageDescriptors) {
	t.Helper()
	for i := 0; i < messages.Len(); i++ {
		message := messages.Get(i)
		if message.ReservedRanges().Len() > 0 || message.ReservedNames().Len() > 0 {
			t.Errorf("%s has reserved ranges or names; keep canonical clean-slate numbering", message.FullName())
		}
		fields := message.Fields() // Includes oneof members in source order.
		for j := 0; j < fields.Len(); j++ {
			field := fields.Get(j)
			if want := protoreflect.FieldNumber(j + 1); field.Number() != want {
				t.Errorf("%s has field number %d, want %d", field.FullName(), field.Number(), want)
			}
		}
		checkFieldNumbers(t, message.Messages())
		checkEnumNumbers(t, message.Enums())
	}
}

func checkEnumNumbers(t *testing.T, enums protoreflect.EnumDescriptors) {
	t.Helper()
	for i := 0; i < enums.Len(); i++ {
		enumDesc := enums.Get(i)
		if enumDesc.ReservedRanges().Len() > 0 || enumDesc.ReservedNames().Len() > 0 {
			t.Errorf("%s has reserved ranges or names; keep canonical clean-slate numbering", enumDesc.FullName())
		}
		values := enumDesc.Values()
		for j := 0; j < values.Len(); j++ {
			val := values.Get(j)
			if want := protoreflect.EnumNumber(j); val.Number() != want {
				t.Errorf("%s has enum number %d, want %d", val.FullName(), val.Number(), want)
			}
			if j == 0 && !strings.HasSuffix(string(val.Name()), "_UNSPECIFIED") {
				t.Errorf("%s zero value %s must end with _UNSPECIFIED", enumDesc.FullName(), val.Name())
			}
		}
	}
}
