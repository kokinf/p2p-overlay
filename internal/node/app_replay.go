package node

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
)

func (n *Node) loadAppReplay(now int64) error {
	n.appReplayDir = filepath.Join(n.Config.Node.StateDir, "app-replay")
	if err := os.MkdirAll(n.appReplayDir, 0700); err != nil {
		return err
	}
	entries, err := os.ReadDir(n.appReplayDir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if _, err := hex.DecodeString(name); len(name) != 64 || err != nil {
			continue
		}
		data, err := os.ReadFile(filepath.Join(n.appReplayDir, name))
		if err != nil {
			return err
		}
		if len(data) != 8 {
			return errors.New("invalid application replay state")
		}
		n.seenApp[name] = int64(binary.BigEndian.Uint64(data))
	}
	n.pruneAppReplay(now)
	return nil
}

func (n *Node) saveAppReplay(key string, expires int64) error {
	file, err := os.CreateTemp(n.appReplayDir, ".replay-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := file.Write(binary.BigEndian.AppendUint64(nil, uint64(expires)))
	if err := errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), filepath.Join(n.appReplayDir, key)); err != nil {
		return err
	}
	n.seenApp[key] = expires
	return nil
}

func (n *Node) pruneAppReplay(now int64) {
	for key, expires := range n.seenApp {
		if now >= expires {
			if err := os.Remove(filepath.Join(n.appReplayDir, key)); err == nil || errors.Is(err, os.ErrNotExist) {
				delete(n.seenApp, key)
			}
		}
	}
}
