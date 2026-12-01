package tests

import (
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"p2p-overlay/internal/identity"
	"p2p-overlay/internal/nodeid"
	"p2p-overlay/internal/records"
)

func TestSignedNodeRecordVector(t *testing.T) {
	publicKey, _ := hex.DecodeString("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a")
	id, _ := nodeid.ParseHex("21fe31dfa154a261626bf854046fd2271b7bed4b6abe45aa58877ef47f9721b9")
	signature, _ := hex.DecodeString("35a23569d28e3c80ec26b44bdfda9d5467600342c7d357f773a292a4de1f52a6bd481521c67d90f7c22ca893b5ec5b76b5dae37bdd03149206f510ca603c9e0e")
	rec := &records.NodeRecord{
		NodeID: id, PublicKey: publicKey, Addresses: []string{"127.0.0.1:9000"},
		Seq: 1, IssuedAt: 1767225600, ExpiresAt: 1767225780, Signature: signature,
	}
	if !ed25519.Verify(publicKey, rec.CanonicalBytes(), rec.Signature) {
		t.Fatal("canonical representation does not match the reference signature")
	}
	if got := rec.DHTKey().String(); got != "49dea0cdef52a1e06b8fcb826bb7295b35a3c5a5affc77b057d566ba7396f7de" {
		t.Fatalf("record key: %s", got)
	}
}

func TestSequenceFloorSurvivesStoreRestart(t *testing.T) {
	id, err := identity.LoadOrCreate(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	s, err := records.OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	record := &records.NodeRecord{
		NodeID: id.NodeID(), PublicKey: id.PublicKey, Addresses: []string{"127.0.0.1:9000"},
		Seq: 2, IssuedAt: now.Unix(), ExpiresAt: now.Add(time.Minute).Unix(),
	}
	record.Sign(id)
	if err := s.Put(record.DHTKey(), record); err != nil {
		t.Fatal(err)
	}
	s, err = records.OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	record.Seq = 1
	record.Sign(id)
	if err := s.Put(record.DHTKey(), record); !errors.Is(err, records.ErrSequenceRollback) {
		t.Fatalf("expected rollback rejection after restart, got %v", err)
	}
}

func TestRecordValidationAndRollback(t *testing.T) {
	id, _ := identity.LoadOrCreate(t.TempDir())

	rec := &records.NodeRecord{
		NodeID:    id.NodeID(),
		PublicKey: id.PublicKey,
		Addresses: []string{"127.0.0.1:9000"},
		Seq:       1,
		IssuedAt:  time.Now().Unix(),
		ExpiresAt: time.Now().Add(1 * time.Minute).Unix(),
	}
	rec.Sign(id)

	if err := rec.Validate(); err != nil {
		t.Fatalf("valid record rejected: %v", err)
	}

	rec.Signature[0] ^= 0xFF
	if err := rec.Validate(); err == nil {
		t.Fatal("invalid signature accepted")
	}
	rec.Sign(id)

	store := records.NewStore()
	key := rec.DHTKey()

	if err := store.Put(key, rec); err != nil {
		t.Fatalf("first put failed: %v", err)
	}

	oldRec := *rec
	oldRec.Seq = 0
	oldRec.Sign(id)
	if err := store.Put(key, &oldRec); err != records.ErrSequenceRollback {
		t.Fatalf("expected rollback error, got: %v", err)
	}
}

func TestAliasNormalization(t *testing.T) {
	alias1 := "  MyNode "
	alias2 := "mynode"
	if records.NormalizeAlias(alias1) != alias2 {
		t.Fatal("alias not normalized correctly")
	}
}

func TestRecordNegativeClassesAndStoreIsolation(t *testing.T) {
	id, err := identity.LoadOrCreate(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	valid := &records.NodeRecord{NodeID: id.NodeID(), PublicKey: id.PublicKey, Addresses: []string{"127.0.0.1:1234"}, Seq: 2, IssuedAt: time.Now().Unix(), ExpiresAt: time.Now().Add(time.Minute).Unix()}
	valid.Sign(id)
	cases := map[string]func(*records.NodeRecord){"identity": func(r *records.NodeRecord) { r.NodeID[0] ^= 1 }, "signature": func(r *records.NodeRecord) { r.Signature[0] ^= 1 }, "expired": func(r *records.NodeRecord) { r.ExpiresAt = time.Now().Unix() - 1; r.Sign(id) }, "address": func(r *records.NodeRecord) { r.Addresses = []string{"127.0.0.1:0"}; r.Sign(id) }, "future": func(r *records.NodeRecord) {
		r.IssuedAt = time.Now().Add(time.Hour).Unix()
		r.ExpiresAt = r.IssuedAt + 60
		r.Sign(id)
	}, "hostname": func(r *records.NodeRecord) { r.Addresses = []string{"invalid host:9000"}; r.Sign(id) }, "alias-size": func(r *records.NodeRecord) { r.Alias = string(make([]byte, 129)); r.Sign(id) }}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			r := records.Clone(valid)
			mutate(r)
			if r.Validate() == nil {
				t.Fatal("invalid record accepted")
			}
		})
	}
	store := records.NewStore()
	key := valid.DHTKey()
	if err := store.Put(key, valid); err != nil {
		t.Fatal(err)
	}
	valid.Seq = 0
	valid.Addresses[0] = "bad"
	got, _ := store.Get(key)
	if got.Seq != 2 || got.Addresses[0] == "bad" {
		t.Fatal("caller mutated stored record")
	}
	got.Seq = 0
	got, _ = store.Get(key)
	if got.Seq != 2 {
		t.Fatal("reader mutated store")
	}
}
