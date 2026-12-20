// Command matrixpolicy reads the effective local Compose configuration. Never
// persist the full configuration (it can contain credentials) in a capture.
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"

	"github.com/anaregdesign/hitch/store/internal/config"
)

type settings struct {
	PeerPolicy string `json:"peer_policy"`
	Precheck   bool   `json:"check_before_propose"`
}

func main() {
	var fixture struct {
		Services map[string]struct{ Environment map[string]string }
	}
	if err := json.NewDecoder(os.Stdin).Decode(&fixture); err != nil {
		log.Fatal(err)
	}
	var common settings
	for id := 1; id <= 3; id++ {
		env := fixture.Services[fmt.Sprintf("store-%d", id)].Environment
		cfg, err := config.Parse(nil, func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		})
		if err != nil {
			log.Fatalf("store-%d: %v", id, err)
		}
		next := settings{cfg.PeerPolicy(), cfg.CheckBeforePropose}
		if cfg.StoreID != uint64(id) || (id > 1 && common != next) {
			log.Fatalf("store-%d: inconsistent matrix identity, messaging, clock or precheck policy", id)
		}
		common = next
	}
	if err := json.NewEncoder(os.Stdout).Encode(common); err != nil {
		log.Fatal(err)
	}
}
