package sdk

import (
	"context"
	"testing"
	"time"
)

// Isolate request binding, deadlines and dynamic dispatch from routing,
// serialization, scheduling at a remote process and network variance.
type localRead struct {
	backend
	reply GetResponse
}

func (*localRead) Close() {}

func (r *localRead) Get(_ context.Context, _ *GetRequest) (*GetResponse, error) {
	return &r.reply, nil
}

func BenchmarkGetDispatch(b *testing.B) {
	client := newClient(&localRead{}, time.Second)
	defer client.Close()
	space, err := client.Keyspace("default")
	if err != nil {
		b.Fatal(err)
	}
	q := &GetRequest{Key: []byte("key")}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := space.Get(b.Context(), q); err != nil {
			b.Fatal(err)
		}
	}
}
