package catalog

import (
	"encoding/json"
	"errors"
)

func controlOutcome(result any, err error) ([]byte, error) {
	if err != nil {
		return topologyOutcome(nil, err)
	}
	raw, err := json.Marshal(result)
	return append([]byte{0}, raw...), err
}

func decodeControlOutcome(raw []byte, result any) error {
	if len(raw) == 0 || int(raw[0]) >= len(topologyErrors) {
		return errors.New("invalid Catalog control outcome")
	}
	if err := topologyErrors[raw[0]]; err != nil {
		return err
	}
	return json.Unmarshal(raw[1:], result)
}
