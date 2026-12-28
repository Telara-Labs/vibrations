package storetest

import (
	"path/filepath"
	"testing"

	"github.com/Telara-Labs/vibrations"
)

func TestSQLiteStore(t *testing.T) {
	Run(t, func(t *testing.T) Fixture {
		store, err := coordination.OpenSQLite(filepath.Join(t.TempDir(), "c.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { store.Close() })
		return Fixture{Store: store, Workspace: "w1", OtherWorkspace: "w2", Body: func(_, text string) []byte { return []byte(text) }}
	})
}
