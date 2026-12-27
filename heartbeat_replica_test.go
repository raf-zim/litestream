package litestream_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/internal/testingutil"
)

// unreachableClient fails every listing while down is set, as a replica that
// can't be reached (or no longer accepts the key) would.
type unreachableClient struct {
	litestream.ReplicaClient
	down atomic.Bool
}

func (c *unreachableClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	if c.down.Load() {
		return nil, errors.New("replica unreachable")
	}
	return c.ReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
}

// TestStore_Heartbeat_VerifiesReplica checks that a database which is synced
// but idle only counts as healthy while its replica can be reached. An idle
// sync uploads nothing and so never contacts the replica.
func TestStore_Heartbeat_VerifiesReplica(t *testing.T) {
	// pings opens a store over db with a heartbeat, and returns how many pings
	// were sent within 300ms.
	pings := func(t *testing.T, db *litestream.DB) int64 {
		t.Helper()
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
		return n.Load()
	}

	// synced opens a database with a table, replicated, then syncs it again
	// with nothing new: an idle sync, which still records success.
	synced := func(t *testing.T) (*litestream.DB, *unreachableClient) {
		t.Helper()
		db, sqldb := testingutil.MustOpenDBs(t)
		t.Cleanup(func() { testingutil.MustCloseDBs(t, db, sqldb) })
		client := &unreachableClient{ReplicaClient: db.Replica.Client}
		db.Replica.Client = client
		if _, err := sqldb.ExecContext(t.Context(), `CREATE TABLE t (id INT)`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := db.Replica.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		return db, client
	}
	idleSync := func(t *testing.T, db *litestream.DB) {
		t.Helper()
		if err := db.Replica.Sync(t.Context()); err != nil {
			t.Fatalf("idle sync: %v", err)
		}
	}

	t.Run("Reachable", func(t *testing.T) {
		db, _ := synced(t)
		idleSync(t, db)
		if got := pings(t, db); got != 1 {
			t.Fatalf("pings=%d, want 1", got)
		}
	})

	t.Run("Unreachable", func(t *testing.T) {
		db, client := synced(t)
		client.down.Store(true)
		idleSync(t, db)
		if db.LastSuccessfulSyncAt().IsZero() {
			t.Fatal("expected the idle sync to record success")
		}
		if got := pings(t, db); got != 0 {
			t.Fatalf("pings=%d, want 0 while the replica is unreachable", got)
		}
	})

}
