package coordination

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"strings"
)

type LocalAuth struct {
	Workspace string
	Session   string
}

func (a LocalAuth) Identify(_ context.Context, meta map[string]string) (Identity, error) {
	u, err := user.Current()
	if err != nil {
		return Identity{}, fmt.Errorf("resolve local user: %w", err)
	}
	session := meta["session"]
	if session == "" {
		session = a.Session
	}
	if session == "" {
		return Identity{}, fmt.Errorf("%w: a session id is required", ErrBadInput)
	}
	workspace := a.Workspace
	if workspace == "" {
		workspace = "local"
	}
	return Identity{Workspace: workspace, User: u.Uid, Session: session, Client: meta["client"]}, nil
}

type FixedPolicy struct{ Level Reach }

func (p FixedPolicy) Reach(context.Context, Identity) (Reach, error) {
	if p.Level == "" {
		return ReachOwn, nil
	}
	return p.Level, nil
}

type KeySealer struct{ aead cipher.AEAD }

func NewKeySealer(key []byte) (*KeySealer, error) {
	if len(key) != 32 {
		return nil, fmt.Errorf("%w: key must be 32 bytes", ErrBadInput)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &KeySealer{aead: aead}, nil
}

func LoadKeySealer(path string) (*KeySealer, error) {
	key, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		key = make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			return nil, err
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return nil, err
		}
		if err := os.WriteFile(path, key, 0o600); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	return NewKeySealer(key)
}

func (s *KeySealer) Seal(aad string, plain []byte) ([]byte, error) {
	nonce := make([]byte, s.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return s.aead.Seal(nonce, nonce, plain, []byte(aad)), nil
}

func (s *KeySealer) Open(aad string, sealed []byte) ([]byte, error) {
	n := s.aead.NonceSize()
	if len(sealed) < n {
		return nil, fmt.Errorf("%w: sealed value is too short", ErrBadInput)
	}
	return s.aead.Open(nil, sealed[:n], sealed[n:], []byte(aad))
}

func ResourceKey(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", fmt.Errorf("%w: resource is empty", ErrBadInput)
	}
	if isTicket(s) {
		return "ticket:" + strings.ToUpper(s), nil
	}
	if i := strings.Index(s, "://"); i > 0 {
		scheme := strings.ToLower(s[:i])
		rest := s[i+3:]
		if j := strings.IndexAny(rest, "?#"); j >= 0 {
			rest = rest[:j]
		}
		host, path, _ := strings.Cut(rest, "/")
		path = strings.TrimRight(filepath.ToSlash(filepath.Clean("/"+path)), "/")
		return "url:" + scheme + "://" + strings.ToLower(host) + path, nil
	}
	return "path:" + filepath.ToSlash(filepath.Clean(s)), nil
}

func isTicket(s string) bool {
	i := strings.LastIndex(s, "-")
	if i < 2 || i == len(s)-1 {
		return false
	}
	for _, r := range s[:i] {
		if !(r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9') {
			return false
		}
	}
	if s[0] >= '0' && s[0] <= '9' {
		return false
	}
	for _, r := range s[i+1:] {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

type PolicyFunc func(ctx context.Context, who Identity) (Reach, error)

func (f PolicyFunc) Reach(ctx context.Context, who Identity) (Reach, error) { return f(ctx, who) }
