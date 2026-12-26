//go:build e2e

package main_test

// Fakes of the gateway's two neighbours, team-manager and usage-ledger: real
// HTTP servers answering their internal APIs in the shapes of the contracts
// (resources/contracts/http), so the gateway's own clients are exercised
// end to end. The fake team-manager also publishes tenancy events to Kafka,
// as the real one does through its outbox, so the gateway reloads its keys
// at once.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/switchyard-hq/llm-gateway/internal/platform"
)

const (
	// tenancyTopic and usageTopic must match tenancyfeed.Topic and
	// usagepublisher.Topic.
	tenancyTopic = "switchyard.tenancy.v1"
	usageTopic   = "switchyard.usage.v1"
	// monthLayout is the month query parameter's layout (YYYY-MM).
	monthLayout = "2006-01"
	// keyPrefixLength is how much of a key a key.issued event names.
	keyPrefixLength = 10
)

var errUnknownKey = errors.New("unknown key")

// teamLimits are the limits of a team the fake team-manager creates. A zero
// budget means no budget.
type teamLimits struct {
	rps, burst   int
	budgetMicros int64
}

// issuedKey is a key the fake team-manager issued.
type issuedKey struct {
	teamID, keyID, plaintext string
}

// snapshotCredential and snapshotTeam are the key snapshot's items, as
// team-manager-internal.v1.yaml has them.
type snapshotCredential struct {
	KeyID     string       `json:"key_id"`
	KeyHash   string       `json:"key_hash"`
	ExpiresAt *time.Time   `json:"expires_at"`
	Team      snapshotTeam `json:"team"`
}

type snapshotTeam struct {
	ID             string `json:"id"`
	Slug           string `json:"slug"`
	RateLimitRPS   int    `json:"rate_limit_rps"`
	RateLimitBurst int    `json:"rate_limit_burst"`
	BudgetMicros   int64  `json:"budget_micros"`
}

// fakeTeamManager serves GET /internal/v1/key-snapshot from the keys it
// issued and has not revoked.
type fakeTeamManager struct {
	server        *httptest.Server
	eventProducer *kgo.Client
	eventSchema   *jsonschema.Schema
	snapshots     atomic.Int64 // snapshot requests answered

	mu          sync.Mutex
	credentials map[string]snapshotCredential // by key ID
}

// startFakeTeamManager serves a fake team-manager on addr ("127.0.0.1:0"
// for any port), publishing tenancy events through broker. The caller
// closes it.
func startFakeTeamManager(addr, broker string) (*fakeTeamManager, error) {
	ctx, cancel := context.WithTimeout(context.Background(), containerTimeout)
	defer cancel()
	producer, err := platform.NewKafkaProducer(ctx, []string{broker}, "fake-team-manager")
	if err != nil {
		return nil, err
	}
	// The topic is team-manager's to create.
	if err := platform.EnsureKafkaTopic(ctx, producer, platform.KafkaTopic{
		Name: tenancyTopic, Partitions: 3, Replicas: 1,
	}); err != nil {
		producer.Close()
		return nil, err
	}
	schema, err := compileContract("events/tenancy-event.v1.json")
	if err != nil {
		producer.Close()
		return nil, err
	}
	fake := &fakeTeamManager{eventProducer: producer, eventSchema: schema, credentials: map[string]snapshotCredential{}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /internal/v1/key-snapshot", fake.keySnapshot)
	if fake.server, err = serveOn(addr, mux); err != nil {
		producer.Close()
		return nil, err
	}
	return fake, nil
}

// URL is the fake's base URL.
func (f *fakeTeamManager) URL() string { return f.server.URL }

// close stops serving and publishing.
func (f *fakeTeamManager) close() {
	f.server.Close()
	f.eventProducer.Close()
}

func (f *fakeTeamManager) keySnapshot(w http.ResponseWriter, r *http.Request) {
	if !hasServiceToken(r) {
		writeServiceTokenError(w)
		return
	}
	f.mu.Lock()
	credentials := make([]snapshotCredential, 0, len(f.credentials))
	for _, credential := range f.credentials {
		credentials = append(credentials, credential)
	}
	f.mu.Unlock()
	f.snapshots.Add(1)
	writeJSON(w, http.StatusOK, map[string]any{"generated_at": time.Now().UTC(), "credentials": credentials})
}

// issue creates a team with limits and a key for it, expiring at expiresAt
// (never when nil), and publishes team.created and key.issued.
func (f *fakeTeamManager) issue(slug string, limits teamLimits, expiresAt *time.Time) (issuedKey, error) {
	issued := issuedKey{teamID: uuid.NewString(), keyID: uuid.NewString(), plaintext: "sk-sy-" + rand.Text()}
	sum := sha256.Sum256([]byte(issued.plaintext))
	credential := snapshotCredential{
		KeyID: issued.keyID, KeyHash: hex.EncodeToString(sum[:]), ExpiresAt: expiresAt,
		Team: snapshotTeam{
			ID: issued.teamID, Slug: slug, RateLimitRPS: limits.rps, RateLimitBurst: limits.burst,
			BudgetMicros: limits.budgetMicros,
		},
	}
	f.mu.Lock()
	f.credentials[issued.keyID] = credential
	f.mu.Unlock()

	created := map[string]any{
		"type": "team.created", "slug": slug, "name": slug, "rps": limits.rps, "burst": limits.burst,
		"budget_micros": limits.budgetMicros,
	}
	keyIssued := map[string]any{
		"type": "key.issued", "key_id": issued.keyID, "name": "e2e", "prefix": issued.plaintext[:keyPrefixLength],
	}
	if expiresAt != nil {
		keyIssued["expires_at"] = expiresAt.UTC().Format(time.RFC3339Nano)
	}
	return issued, f.publish(issued.teamID, created, keyIssued)
}

// revoke removes a key from the snapshot and publishes key.revoked.
func (f *fakeTeamManager) revoke(keyID string) error {
	f.mu.Lock()
	credential, ok := f.credentials[keyID]
	delete(f.credentials, keyID)
	f.mu.Unlock()
	if !ok {
		return fmt.Errorf("revoke %s: %w", keyID, errUnknownKey)
	}
	return f.publish(credential.Team.ID, map[string]any{"type": "key.revoked", "key_id": keyID})
}

// publish sends events for teamID to the tenancy topic, each checked
// against the contract first, keyed by the team, with the event_type header.
func (f *fakeTeamManager) publish(teamID string, events ...map[string]any) error {
	records := make([]*kgo.Record, 0, len(events))
	for _, event := range events {
		event["team_id"] = teamID
		event["occurred_at"] = time.Now().UTC().Format(time.RFC3339Nano)
		value, err := json.Marshal(event)
		if err != nil {
			return err
		}
		var decoded any
		if err := json.Unmarshal(value, &decoded); err != nil {
			return err
		}
		if err := f.eventSchema.Validate(decoded); err != nil {
			return fmt.Errorf("the fake broke the tenancy event contract: %w", err)
		}
		records = append(records, &kgo.Record{
			Topic: tenancyTopic, Key: []byte(teamID), Value: value,
			Headers: []kgo.RecordHeader{{Key: "event_type", Value: []byte(event["type"].(string))}},
		})
	}
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	return f.eventProducer.ProduceSync(ctx, records...).FirstErr()
}

// fakeUsageLedger serves GET /internal/v1/teams/{team_id}/month-spend from
// the spend set with setMonthSpend; a team with none set spent 0.
type fakeUsageLedger struct {
	server   *httptest.Server
	requests atomic.Int64 // month-spend requests answered

	mu    sync.Mutex
	spend map[string]int64 // micro-dollars this month, by team ID
}

// startFakeUsageLedger serves a fake usage-ledger on addr ("127.0.0.1:0"
// for any port). The caller closes it.
func startFakeUsageLedger(addr string) (*fakeUsageLedger, error) {
	fake := &fakeUsageLedger{spend: map[string]int64{}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /internal/v1/teams/{team_id}/month-spend", fake.monthSpend)
	var err error
	if fake.server, err = serveOn(addr, mux); err != nil {
		return nil, err
	}
	return fake, nil
}

// URL is the fake's base URL.
func (f *fakeUsageLedger) URL() string { return f.server.URL }

// close stops serving.
func (f *fakeUsageLedger) close() { f.server.Close() }

// setMonthSpend sets what teamID has spent this month.
func (f *fakeUsageLedger) setMonthSpend(teamID string, micros int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.spend[teamID] = micros
}

func (f *fakeUsageLedger) monthSpend(w http.ResponseWriter, r *http.Request) {
	if !hasServiceToken(r) {
		writeServiceTokenError(w)
		return
	}
	teamID, month := r.PathValue("team_id"), r.URL.Query().Get("month")
	if _, err := uuid.Parse(teamID); err != nil || month != time.Now().UTC().Format(monthLayout) {
		writeJSON(w, http.StatusBadRequest, errorBody("month must be this month, as YYYY-MM", "invalid_request"))
		return
	}
	f.mu.Lock()
	spent := f.spend[teamID]
	f.mu.Unlock()
	f.requests.Add(1)
	writeJSON(w, http.StatusOK, map[string]any{"team_id": teamID, "month": month, "spent_micros": spent})
}

// serveOn serves handler on addr.
func serveOn(addr string, handler http.Handler) (*httptest.Server, error) {
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", addr)
	if err != nil {
		return nil, err
	}
	server := httptest.NewUnstartedServer(handler)
	_ = server.Listener.Close()
	server.Listener = listener
	server.Start()
	return server, nil
}

// hasServiceToken reports whether r carries the service token.
func hasServiceToken(r *http.Request) bool {
	return r.Header.Get("Authorization") == "Bearer "+testServiceToken
}

func writeServiceTokenError(w http.ResponseWriter) {
	writeJSON(w, http.StatusUnauthorized, errorBody("a valid service token is required", "invalid_service_token"))
}

func errorBody(message, code string) map[string]any {
	return map[string]any{"error": map[string]string{"message": message, "type": "invalid_request_error", "code": code}}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	data, err := json.Marshal(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

// compileContract compiles a JSON Schema from resources/contracts.
func compileContract(name string) (*jsonschema.Schema, error) {
	path := filepath.Join("..", "..", "resources", "contracts", filepath.FromSlash(name))
	file, err := os.Open(path) //nolint:gosec // a fixed path in the repository
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	document, err := jsonschema.UnmarshalJSON(file)
	if err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	if err := compiler.AddResource(path, document); err != nil {
		return nil, err
	}
	return compiler.Compile(path)
}
