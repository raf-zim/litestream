package litestream_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/internal/testingutil"
)

// TestStore_Heartbeat_DatabaseReplaced checks that the heartbeat stops when
// the file at the database's path is no longer the one Litestream has open,
// whose changes it would no longer see.
func TestStore_Heartbeat_DatabaseReplaced(t *testing.T) {
	db, sqldb := testingutil.MustOpenDBs(t)
	t.Cleanup(func() { testingutil.MustCloseDBs(t, db, sqldb) })
	if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Put another file in its place, as a restore by hand might.
	data, err := os.ReadFile(db.Path())
	if err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(filepath.Dir(db.Path()), "replacement")
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, db.Path()); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatalf("idle sync: %v", err)
	}

	var n atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	store := litestream.NewStore([]*litestream.DB{db}, litestream.CompactionLevels{{Level: 0}})
	store.CompactionMonitorEnabled = false
	store.HeartbeatCheckInterval = 10 * time.Millisecond
	store.Heartbeat = litestream.NewHeartbeatClient(server.URL, time.Minute)
	if err := store.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if err := store.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := n.Load(); got != 0 {
		t.Fatalf("pings=%d, want 0 once the database file was replaced", got)
	}
}
