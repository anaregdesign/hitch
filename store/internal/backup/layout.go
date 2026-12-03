package backup

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"maps"
	"slices"
)

type RestoreLayout struct {
	Digest [sha256.Size]byte
	Splits [][]byte
}

func LayoutForRestore(manifest Manifest) (RestoreLayout, error) {
	if len(manifest.Shards) == 0 {
		return RestoreLayout{}, errors.New("restore layout has no shards")
	}
	body, err := json.Marshal(manifest)
	if err != nil {
		return RestoreLayout{}, err
	}
	layout := RestoreLayout{Digest: sha256.Sum256(body)}
	for _, shard := range manifest.Shards[1:] {
		layout.Splits = append(layout.Splits, shard.Route.Range.Start)
	}
	return layout, nil
}

// BootstrapDigest binds the requested incarnation to the canonical deployment
// inputs and, for restore, the verified manifest. The first 16 bytes are the
// effective live incarnation.
func BootstrapDigest(requested []byte, seeds map[uint64]string, splits [][]byte, cutDigest []byte) [sha256.Size]byte {
	plan := append([]byte("hitch-bootstrap-layout-v1\x00"), requested...)
	plan = binary.BigEndian.AppendUint32(plan, uint32(len(seeds)))
	for _, id := range slices.Sorted(maps.Keys(seeds)) {
		origin := seeds[id]
		plan = binary.BigEndian.AppendUint64(plan, id)
		plan = binary.BigEndian.AppendUint32(plan, uint32(len(origin)))
		plan = append(plan, origin...)
	}
	plan = binary.BigEndian.AppendUint32(plan, uint32(len(splits)))
	for _, boundary := range splits {
		plan = binary.BigEndian.AppendUint32(plan, uint32(len(boundary)))
		plan = append(plan, boundary...)
	}
	plan = binary.BigEndian.AppendUint32(plan, uint32(len(cutDigest)))
	return sha256.Sum256(append(plan, cutDigest...))
}
