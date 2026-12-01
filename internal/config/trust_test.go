package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBootstrapPinsAndAdmissionConfig(t *testing.T) {
	c := &Config{DHT: DHTConfig{K: 3}, Bootstrap: BootstrapConfig{Peers: []string{"seed:9000"}}}
	if c.Validate() == nil {
		t.Fatal("unpinned bootstrap accepted by default")
	}
	c.Bootstrap.AllowUnpinned = true
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.Bootstrap.AllowUnpinned = false
	c.Bootstrap.Pins = map[string]string{"seed:9000": strings.Repeat("ab", 32)}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.Admission.Mode = "allowlist"
	if c.Validate() == nil {
		t.Fatal("empty allowlist accepted")
	}
	c.Admission.NodeIDs = []string{strings.Repeat("ab", 32)}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.Bootstrap.Pins["seed:9000"] = "invalid"
	if c.Validate() == nil {
		t.Fatal("invalid pin accepted")
	}
}

func TestDeploymentLimits(t *testing.T) {
	cfg := Config{DHT: DHTConfig{K: 3}, Files: FileConfig{MaxBytes: 1048576, BlockBytes: 8192}, Tunnel: TunnelConfig{FailureThreshold: 5}}
	if err := cfg.Validate(); err != nil || cfg.Files.BlockLimit() != 8192 || cfg.Files.SizeLimit() != 1048576 || cfg.Tunnel.FailureLimit() != 5 {
		t.Fatalf("configured limits: %v", err)
	}
	cfg.Node.IDBits = 128
	if cfg.Validate() == nil {
		t.Fatal("incompatible identity width accepted")
	}
	cfg.Node.IDBits = 256
	cfg.Files.BlockBytes = 65536
	if cfg.Validate() == nil {
		t.Fatal("oversized blocks accepted")
	}
}

func TestTrustedPinFromEnvironment(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ring.yaml")
	if err := os.WriteFile(path, []byte("dht: {k: 3}\nbootstrap: {peers: ['localhost:9000'], pins: {'localhost:9000': 'env:P2P_TEST_PIN'}}"), 0600); err != nil {
		t.Fatal(err)
	}
	pin := strings.Repeat("12", 32)
	t.Setenv("P2P_TEST_PIN", pin)
	cfg, err := Load(path)
	if err != nil || cfg.Bootstrap.Pins["localhost:9000"] != pin || cfg.Validate() != nil {
		t.Fatalf("pin resolution: %v", err)
	}
}
