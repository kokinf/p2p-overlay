package tests

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"p2p-overlay/internal/identity"
)

func TestIdentityPersistent(t *testing.T) {
	dir := t.TempDir()
	id1, err := identity.LoadOrCreate(dir)
	if err != nil {
		t.Fatal(err)
	}
	nid1 := id1.NodeID()

	id2, err := identity.LoadOrCreate(dir)
	if err != nil {
		t.Fatal(err)
	}
	nid2 := id2.NodeID()

	if nid1 != nid2 {
		t.Fatalf("node id changed: %s vs %s", nid1, nid2)
	}
	if _, err := os.Stat(filepath.Join(dir, "identity.key")); err != nil {
		t.Fatalf("private key not stored: %v", err)
	}
}

func TestNodeIDFromPublicKey(t *testing.T) {
	dir := t.TempDir()
	id, err := identity.LoadOrCreate(dir)
	if err != nil {
		t.Fatal(err)
	}
	computed, err := identity.NodeIDFromPublicKey(id.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	if computed != id.NodeID() {
		t.Fatalf("mismatch: %s vs %s", computed, id.NodeID())
	}
	other, _ := identity.LoadOrCreate(t.TempDir())
	if other.NodeID() == id.NodeID() {
		t.Fatal("two fresh nodes produced same id")
	}
}

func TestNodeIDSubstitutionDetected(t *testing.T) {
	a, _ := identity.LoadOrCreate(t.TempDir())
	b, _ := identity.LoadOrCreate(t.TempDir())
	computed, _ := identity.NodeIDFromPublicKey(b.PublicKey)
	if computed == a.NodeID() {
		t.Fatal("substituted public key produced matching id")
	}
}

func TestNodeIDKnownVector(t *testing.T) {
	pub, err := hex.DecodeString("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a")
	if err != nil {
		t.Fatal(err)
	}
	got, err := identity.NodeIDFromPublicKey(pub)
	if err != nil || got.String() != "21fe31dfa154a261626bf854046fd2271b7bed4b6abe45aa58877ef47f9721b9" {
		t.Fatalf("NodeID %s: %v", got, err)
	}
}
