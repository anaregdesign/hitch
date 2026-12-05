package checkpoint

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"testing"
)

func TestRejectedArtifactLeavesNoStage(t *testing.T) {
	dir := t.TempDir()
	t.Run("encoded size", func(t *testing.T) {
		a, err := Stage(t.Context(), dir, 10, func(w io.Writer) error {
			_, err := io.WriteString(w, "over budget")
			return err
		})
		if a != nil || !errors.Is(err, ErrSize) {
			t.Fatalf("oversized artifact: %v, %v", a, err)
		}
	})
	t.Run("interrupted stream", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		a, err := Stage(ctx, dir, 1<<20, func(w io.Writer) error {
			if _, err := w.Write(make([]byte, 128<<10)); err != nil {
				return err
			}
			cancel()
			return ctx.Err()
		})
		if a != nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("interrupted artifact: %v, %v", a, err)
		}
	})
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 0 {
		t.Fatalf("rejected artifacts left staging files: %v, %v", files, err)
	}
	if err := CheckSpace(dir, math.MaxUint64); !errors.Is(err, ErrSpace) {
		t.Fatalf("insufficient space guard failed: %v", err)
	}
}
