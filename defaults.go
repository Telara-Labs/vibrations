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
		if err := createKey(path); err != nil {
			return nil, fmt.Errorf("create the key file: %w", err)
		}
		key, err = os.ReadFile(path)
	}
	if err != nil {
		return nil, err
	}
	return NewKeySealer(key)
}

func createKey(path string) error {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	draft, err := os.CreateTemp(dir, ".key-*")
	if err != nil {
		return err
	}
	defer os.Remove(draft.Name())
	_, err = draft.Write(key)
	if err := errors.Join(err, draft.Sync(), draft.Close()); err != nil {
		return err
	}
	if err := os.Link(draft.Name(), path); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return nil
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

const (
	ticketPrefix = "ticket:"
	urlPrefix    = "url:"
	pathPrefix   = "path:"
)

func ResourceKey(raw string) (string, error) {
	key := raw
	for range 8 {
		next, err := resourceKeyOnce(key)
		if err != nil || next == key {
			return next, err
		}
		key = next
	}
	return "", fmt.Errorf("%w: resource has no stable name", ErrBadInput)
}

func resourceKeyOnce(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	file, isPath := strings.CutPrefix(s, pathPrefix)
	if isPath {
		s = strings.TrimSpace(file)
	}
	if s == "" {
		return "", fmt.Errorf("%w: resource is empty", ErrBadInput)
	}
	if isPath {
		return pathPrefix + filepath.ToSlash(filepath.Clean(s)), nil
	}
	if ticket := strings.TrimPrefix(s, ticketPrefix); isTicket(ticket) {
		return ticketPrefix + strings.ToUpper(ticket), nil
	}
	if scheme, rest, ok := strings.Cut(strings.TrimPrefix(s, urlPrefix), "://"); ok && scheme != "" {
		if j := strings.IndexAny(rest, "?#"); j >= 0 {
			rest = rest[:j]
		}
		host, path, _ := strings.Cut(rest, "/")
		host = host[strings.LastIndex(host, "@")+1:]
		path = strings.TrimRight(filepath.ToSlash(filepath.Clean("/"+path)), "/")
		return urlPrefix + strings.ToLower(scheme) + "://" + strings.ToLower(host) + path, nil
	}
	return pathPrefix + filepath.ToSlash(filepath.Clean(s)), nil
}

func resourceName(key string) string {
	for _, prefix := range []string{ticketPrefix, urlPrefix, pathPrefix} {
		if name, ok := strings.CutPrefix(key, prefix); ok {
			return name
		}
	}
	return key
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
