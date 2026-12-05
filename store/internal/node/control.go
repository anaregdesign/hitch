package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

const catalogControlHop = 600 * time.Millisecond

func postControl(ctx context.Context, client *http.Client, origin, path string, input, output any) error {
	body, err := json.Marshal(input)
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	reply, err := client.Do(request)
	if err != nil {
		return err
	}
	defer reply.Body.Close()
	if reply.StatusCode != http.StatusOK {
		return fmt.Errorf("control procedure %s returned HTTP %d", path, reply.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(reply.Body, splitMaxBody+1))
	if err != nil {
		return err
	}
	if len(raw) > splitMaxBody {
		return errors.New("control response exceeds its budget")
	}
	return json.Unmarshal(raw, output)
}

func (n *Node) callCatalogControl(ctx context.Context, path string, input, output any) error {
	var failure error
	for _, peer := range n.catalogSeedStores() {
		hop, cancel := context.WithTimeout(ctx, catalogControlHop)
		err := postControl(hop, peer.client, peer.origin, path, input, output)
		cancel()
		if err == nil {
			return nil
		}
		failure = errors.Join(failure, err)
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return errors.Join(errors.New("Catalog control leader unavailable"), failure)
}
