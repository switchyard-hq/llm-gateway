package access

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/domain/tenancy"
)

const (
	plaintext = "sk-sy-test-key"
	waitFor   = 2 * time.Second
	tick      = 5 * time.Millisecond
)

// testNow is the clock every snapshot test reads.
func testNow() time.Time { return time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC) }

func testTeam() Team {
	return Team{ID: "team-1", Slug: "support-assist", Limits: tenancy.Limits{RPS: 20, Burst: 40}, BudgetMicros: 300}
}

func credential(expiresAt *time.Time) Credential {
	return Credential{KeyID: "key-1", KeyHash: tenancy.HashKey(plaintext), ExpiresAt: expiresAt, Team: testTeam()}
}

func TestSnapshot_Authenticate(t *testing.T) {
	t.Parallel()
	now := testNow()
	later, earlier := now.Add(time.Hour), now.Add(-time.Hour)
	tests := map[string]struct {
		credentials []Credential
		key         string
		wantErr     error
	}{
		"valid key":           {credentials: []Credential{credential(nil)}, key: plaintext},
		"valid until later":   {credentials: []Credential{credential(&later)}, key: plaintext},
		"unknown key":         {credentials: []Credential{credential(nil)}, key: "sk-sy-other", wantErr: ErrInvalidKey},
		"expired key":         {credentials: []Credential{credential(&earlier)}, key: plaintext, wantErr: ErrInvalidKey},
		"expires exactly now": {credentials: []Credential{credential(&now)}, key: plaintext, wantErr: ErrInvalidKey},
		"revoked or archived": {credentials: nil, key: plaintext, wantErr: ErrInvalidKey}, // the loader leaves them out
		"empty key":           {credentials: []Credential{credential(nil)}, key: "", wantErr: ErrInvalidKey},
	}
	for name, testCase := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := NewSnapshot(testCase.credentials).Authenticate(testCase.key, now)
			if testCase.wantErr != nil {
				require.ErrorIs(t, err, testCase.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, Caller{KeyID: "key-1", Team: testTeam()}, got)
		})
	}
}

// fakeLoader returns the credentials it holds.
type fakeLoader struct {
	mu          sync.Mutex
	credentials []Credential
}

func (f *fakeLoader) Credentials(context.Context) ([]Credential, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.credentials, nil
}

func (f *fakeLoader) set(credentials []Credential) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.credentials = credentials
}

// startSyncer runs a syncer until the test ends.
func startSyncer(t *testing.T, loader *fakeLoader, options SyncerOptions) *Store {
	t.Helper()
	store := &Store{}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		NewSyncer(loader, store, options, slog.New(slog.DiscardHandler)).Run(ctx, nil)
	}()
	t.Cleanup(func() { cancel(); <-done })
	return store
}

func keys(store *Store) int {
	if snapshot := store.Current(); snapshot != nil {
		return snapshot.Len()
	}
	return -1
}

func TestSyncer_RecordsWhenTheSnapshotWasLoaded(t *testing.T) {
	t.Parallel()
	loadedAt := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	store := startSyncer(t, &fakeLoader{}, SyncerOptions{Poll: time.Hour, Now: func() time.Time { return loadedAt }})
	require.Eventually(t, store.Ready, waitFor, tick)
	at, ok := store.LoadedAt()
	require.True(t, ok)
	assert.True(t, loadedAt.Equal(at))
}

func TestSyncer_ReloadsOnPoll(t *testing.T) {
	t.Parallel()
	loader := &fakeLoader{}
	store := startSyncer(t, loader, SyncerOptions{Poll: tick})
	require.Eventually(t, store.Ready, waitFor, tick)

	loader.set([]Credential{credential(nil)})
	require.Eventually(t, func() bool { return keys(store) == 1 }, waitFor, tick)
}
