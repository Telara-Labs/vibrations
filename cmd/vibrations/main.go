package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"

	"github.com/Telara-Labs/vibrations"
)

var version = "dev"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "coordination:", err)
		os.Exit(1)
	}
}

func run() error {
	home, err := os.UserConfigDir()
	if err != nil {
		return err
	}
	dir := flag.String("dir", filepath.Join(home, "vibrations"), "data directory")
	reach := flag.String("reach", "own", "visibility of sessions and channels: own, team or workspace")
	team := flag.String("team", "", "team name for this session")
	workspace := flag.String("workspace", "local", "workspace name")
	session := flag.String("session", "", "session id, generated when empty")
	flag.Parse()
	switch coordination.Reach(*reach) {
	case coordination.ReachOwn, coordination.ReachTeam, coordination.ReachWorkspace:
	default:
		return fmt.Errorf("reach must be own, team or workspace, not %q", *reach)
	}

	if *session == "" {
		b := make([]byte, 6)
		if _, err := rand.Read(b); err != nil {
			return err
		}
		*session = hex.EncodeToString(b)
	}
	sealer, err := coordination.LoadKeySealer(filepath.Join(*dir, "workspace.key"))
	if err != nil {
		return err
	}
	if err := os.MkdirAll(*dir, 0o700); err != nil {
		return err
	}
	svc, err := coordination.Open(coordination.Options{
		Path:          filepath.Join(*dir, "coordination.db"),
		Policy:        coordination.FixedPolicy{Level: coordination.Reach(*reach)},
		Sealer:        sealer,
		HotAfterClose: coordination.LocalHotAfterClose,
	})
	if err != nil {
		return err
	}
	defer svc.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	srv := &coordination.Server{
		Service: svc,
		Auth:    teamAuth{coordination.LocalAuth{Workspace: *workspace, Session: *session}, *team},
		Name:    "vibrations",
		Version: version,
	}
	return srv.Serve(ctx, os.Stdin, os.Stdout)
}

type teamAuth struct {
	coordination.LocalAuth
	team string
}

func (a teamAuth) Identify(ctx context.Context, meta map[string]string) (coordination.Identity, error) {
	id, err := a.LocalAuth.Identify(ctx, meta)
	id.Team = a.team
	return id, err
}
