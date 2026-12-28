package service

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/model"
)

// One writer per panel/tenant/node. Neither secrets nor raw identifiers enter filenames.
type offlineStore struct {
	prefix  string
	lock    *os.File
	seal    cipher.AEAD
	binding [32]byte
}

func openOffline(c *config.Config) (*offlineStore, error) {
	if err := c.ValidateOffline(); err != nil {
		return nil, err
	}
	o, p := c.Offline, c.Panel
	if o == nil || p.NodeID <= 0 || p.Token == "" || p.URL == "" {
		return nil, errors.New("offline requires an explicit panel identity")
	}
	dir := filepath.Clean(o.StateDir)
	if err := privatePath(dir, true); err != nil {
		return nil, err
	}
	if err := privatePath(o.KeyFile, false); err != nil {
		return nil, err
	}
	k, err := os.Open(o.KeyFile)
	if err != nil {
		return nil, err
	}
	defer k.Close()
	key, err := io.ReadAll(io.LimitReader(k, 33))
	if err != nil || len(key) != 32 {
		return nil, errors.New("offline key must contain exactly 32 random bytes")
	}
	defer clear(key)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	identity, _ := json.Marshal([]any{"ordinary-v1", strings.TrimRight(p.URL, "/"), p.NodeID, p.NodeType, p.MachineID})
	prefix := filepath.Join(dir, fmt.Sprintf("%x", sha256.Sum256(identity)))
	// The stable filename also prevents a forgotten authorization from resurfacing
	// after changing a token and later changing it back. Changed bindings fail shut.
	bind, err := json.Marshal([]any{string(identity), p.Token, c.Kernel, c.Cert})
	if err != nil {
		return nil, err
	}
	l, err := lockState(prefix + ".lock")
	if err != nil {
		return nil, err
	}
	return &offlineStore{prefix: prefix, lock: l, seal: aead, binding: sha256.Sum256(bind)}, nil
}

func privatePath(path string, dir bool) error {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return err
	}
	st, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if resolved != filepath.Clean(path) || st.IsDir() != dir || (!dir && !st.Mode().IsRegular()) || st.Mode().Perm()&0077 != 0 || !ownerOnly(st) {
		return errors.New("offline: require private owned files and directory, no links")
	}
	return nil
}

const maxStateBytes = 128 << 20

func (d *offlineStore) read(kind string, out any) error {
	path := d.prefix + kind
	if err := privatePath(path, false); err != nil {
		if os.IsNotExist(err) {
			if _, e := os.Lstat(path); os.IsNotExist(e) {
				return nil
			}
		}
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	buf, err := io.ReadAll(io.LimitReader(f, maxStateBytes+1))
	if err != nil {
		return err
	}
	if len(buf) > maxStateBytes {
		return errors.New("offline state too large")
	}
	b, err := d.seal.Open(nil, nil, buf, append(d.binding[:], kind...))
	if err != nil {
		return errors.New("offline: untrusted state or changed local identity")
	}
	defer clear(b)
	return json.Unmarshal(b, out)
}
func (d *offlineStore) write(kind string, data any) error {
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	defer clear(raw)
	if len(raw)+d.seal.Overhead() > maxStateBytes {
		return errors.New("offline state too large")
	}
	buf := d.seal.Seal(nil, nil, raw, append(d.binding[:], kind...))
	f, err := os.CreateTemp(filepath.Dir(d.prefix), ".sealing-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(buf); err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), d.prefix+kind); err != nil {
		return err
	}
	return d.syncDir()
}
func (d *offlineStore) syncDir() error {
	f, err := os.Open(filepath.Dir(d.prefix))
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
func (d *offlineStore) invalidate() error {
	if err := os.Remove(d.prefix + ".auth"); err != nil && !os.IsNotExist(err) {
		return err
	}
	return d.syncDir()
}

type authority struct {
	Generation                 string
	LastConfigWS, LastUsersWS  int64
	Boot                       string
	BootAt                     time.Duration
	Issued                     time.Time
	Until                      time.Time
	Config                     *model.NodeSpec
	Users                      []model.UserSpec
	PushInterval, PullInterval int
}

func (a authority) remaining(now time.Time, maxAge time.Duration) time.Duration {
	if a.Issued.IsZero() || now.Before(a.Issued) || a.Config == nil || len(a.Users) == 0 {
		return 0
	}
	now = now.Round(0)
	issued := a.Issued.Round(0)
	if now.Before(issued) {
		return 0
	}
	return min(a.Until.Round(0).Sub(now), min(24*time.Hour, maxAge)-now.Sub(issued))
}

func (a authority) left(now time.Time, maxAge time.Duration, boot string, elapsed time.Duration) time.Duration {
	left := a.remaining(now, maxAge)
	if a.Boot == "" || boot == "" {
		return 0
	}
	if a.Boot == boot {
		if elapsed < a.BootAt {
			return 0
		}
		left = min(left, min(maxAge, a.Until.Sub(a.Issued))-(elapsed-a.BootAt))
	}
	return left
}
