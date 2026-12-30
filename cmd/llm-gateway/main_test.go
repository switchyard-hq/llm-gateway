//go:build e2e

// Package main_test is llm-gateway's end-to-end spec. It runs the real Run,
// wired the way production wires it, against fakes of the outside systems:
// config loading, the gateway over real provider adapters talking to a fake
// LLM provider, its neighbours team-manager and usage-ledger as fakes of
// their internal APIs (at the end of this file), Kafka and Valkey in
// containers, health checks and a clean stop.
//
// TestMain mirrors main.go step by step: it starts the resources the
// service needs, builds the config that points at them, starts the service
// and waits until it is ready, runs the scenarios, then shuts the service
// down gracefully and closes the resources. Scenarios that need a different
// config start their own instance with startService.
//
// Files follow the service's design. main_test.go mirrors main.go: the
// harness, its helpers, and the startup scenarios (config, logs, a clean
// stop). Every other file covers one domain or use case end to end, named
// after it: chat_test.go (the chat domain), routing_policy_test.go (the
// model chain), team_keys_test.go (access by team key),
// calls_for_a_team_test.go (the internal API), rate_limit_test.go,
// budget_test.go, observability_test.go. A scenario asserts everything its
// use case changes: the API answer, the counters in Valkey and the usage
// events published to Kafka.
package main_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	main "github.com/switchyard-hq/llm-gateway/cmd/llm-gateway"
	"github.com/switchyard-hq/llm-gateway/internal/mock/llm"
	"github.com/switchyard-hq/llm-gateway/internal/platform"
	"github.com/switchyard-hq/llm-gateway/internal/testutil"
)

const (
	// waitFor bounds each eventual check and shutdown.
	waitFor = 5 * time.Second
	// startupWait bounds a service's startup: longer than waitFor, since
	// scenarios start containers and instances in parallel and share the CPU.
	startupWait = 15 * time.Second
	// requestTimeout bounds one HTTP call from a test, a slow stream included.
	requestTimeout = 30 * time.Second
	// tick is how often an eventual check polls.
	tick = 20 * time.Millisecond
	// The addresses below must match configuration-test.yaml.
	testProfilePort            = "18080"
	testProfileLLMAddr         = "127.0.0.1:18090"
	testProfileTeamManagerAddr = "127.0.0.1:18091"
	testProfileUsageLedgerAddr = "127.0.0.1:18092"
	testProfileKafkaPort       = 19092
	testProfileValkeyPort      = 16379
	// firstTestPort is where freePort starts, clear of the ports above.
	firstTestPort = 20000
	// testValkeyPassword is the Valkey password the service under test gets.
	testValkeyPassword = "e2e-valkey-password" //nolint:gosec // a made-up password for the test container
	// testServiceToken is the token the gateway and its fake neighbours share.
	testServiceToken = "e2e-service-token-0123456789abcdefghij" //nolint:gosec // a made-up token
	// containerTimeout bounds starting and stopping the containers.
	containerTimeout = 3 * time.Minute
	// callersSlug names the team of teamKey, in the metrics' team label.
	callersSlug = "e2e-callers"
)

var errRunStopped = errors.New("the service stopped before it was ready")

// Set once by TestMain, then only read.
var (
	// serviceURL is the base URL of the service TestMain starts. Scenarios
	// that need no special config call it.
	serviceURL string //nolint:gochecknoglobals // see above
	// kafkaBroker and valkeyAddr reach the containers, so scenarios can
	// check what the service published and counted.
	kafkaBroker string //nolint:gochecknoglobals // see above
	valkeyAddr  string //nolint:gochecknoglobals // see above
	// teamManager and usageLedger are the fake neighbours every instance
	// calls, unless a scenario starts its own.
	teamManager *fakeTeamManager //nolint:gochecknoglobals // see above
	usageLedger *fakeUsageLedger //nolint:gochecknoglobals // see above
	// teamKey is an active key of a team with no budget and generous rate
	// limits, which every instance accepts once it has loaded its keys.
	teamKey string //nolint:gochecknoglobals // see above
	// testProfile is the shipped test config, for instanceConfig.
	testProfile string //nolint:gochecknoglobals // see above
)

// portsTried counts the ports freePort has tried, from firstTestPort up.
var portsTried atomic.Int32 //nolint:gochecknoglobals // shared by parallel tests

func TestMain(m *testing.M) {
	os.Exit(runE2E(m))
}

// runE2E does what main.Run does in production, for the e2e tests, and
// returns the exit code.
func runE2E(m *testing.M) int {
	// 1. Resources: the fake LLM provider the gateway calls, Kafka and
	// Valkey, and the fake neighbours.
	llmProvider, err := startFakeLLM(testProfileLLMAddr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "e2e: start the fake LLM provider:", err)
		return 1
	}
	defer llmProvider.Close()
	stopContainers, err := startContainers()
	if err != nil {
		fmt.Fprintln(os.Stderr, "e2e:", err)
		return 1
	}
	defer stopContainers()
	stopNeighbours, err := startNeighbours()
	if err != nil {
		fmt.Fprintln(os.Stderr, "e2e:", err)
		return 1
	}
	defer stopNeighbours()

	// 2. Config: the shipped test profile, which points at those resources;
	// secrets (the service token, fake provider keys) come from testEnv.
	args := []string{"-config", shipped("test")}
	content, err := os.ReadFile(shipped("test"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "e2e: read the test profile:", err)
		return 1
	}
	testProfile = string(content)

	// 3. Start the service and wait until it is ready (it has its keys).
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- main.Run(ctx, io.Discard, args, testEnv) }()
	serviceURL = "http://127.0.0.1:" + testProfilePort
	if err := waitReady(serviceURL, done); err != nil {
		fmt.Fprintln(os.Stderr, "e2e: start the service:", err)
		return 1
	}

	// 4. Run the scenarios.
	code := m.Run()

	// 5. Graceful shutdown: Run must return nil soon after its context ends.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			fmt.Fprintln(os.Stderr, "e2e: the service did not stop cleanly:", err)
			code = 1
		}
	case <-time.After(waitFor):
		fmt.Fprintln(os.Stderr, "e2e: the service did not stop within", waitFor)
		code = 1
	}
	return code
}

// startNeighbours starts the fake team-manager and usage-ledger on the
// test profile's addresses, has team-manager issue teamKey, and returns a
// function that stops them.
func startNeighbours() (func(), error) {
	var err error
	if teamManager, err = startFakeTeamManager(testProfileTeamManagerAddr, kafkaBroker); err != nil {
		return nil, fmt.Errorf("start the fake team-manager: %w", err)
	}
	if usageLedger, err = startFakeUsageLedger(testProfileUsageLedgerAddr); err != nil {
		teamManager.close()
		return nil, fmt.Errorf("start the fake usage-ledger: %w", err)
	}
	stop := func() {
		usageLedger.close()
		teamManager.close()
	}
	issued, err := teamManager.issue(callersSlug, teamLimits{rps: 1000, burst: 2000}, nil)
	if err != nil {
		stop()
		return nil, fmt.Errorf("issue a team key: %w", err)
	}
	teamKey = issued.plaintext
	return stop, nil
}

// startContainers starts Kafka and Valkey and returns a function that
// removes them.
func startContainers() (func(), error) {
	ctx, cancel := context.WithTimeout(context.Background(), containerTimeout)
	defer cancel()
	kafka, err := testutil.StartKafka(ctx, testProfileKafkaPort)
	if err != nil {
		return nil, err
	}
	kafkaBroker = kafka.Broker
	valkey, err := testutil.StartValkey(ctx, testProfileValkeyPort, testValkeyPassword)
	if err != nil {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), containerTimeout)
		defer stopCancel()
		_ = kafka.Stop(stopCtx)
		return nil, err
	}
	valkeyAddr = valkey.Addr
	return func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), containerTimeout)
		defer stopCancel()
		_ = valkey.Stop(stopCtx)
		_ = kafka.Stop(stopCtx)
	}, nil
}

// testEnv is the environment the service under test reads secrets from.
func testEnv(name string) string {
	switch name {
	case "SWITCHYARD_SERVICE_TOKEN":
		return testServiceToken
	case "VALKEY_PASSWORD":
		return testValkeyPassword
	default:
		return fakeKeys(name)
	}
}

// fakeKeys supplies a made-up value for every API key variable.
func fakeKeys(name string) string {
	for _, suffix := range []string{"_KEY", "_KEY_PRIMARY", "_KEY_SECONDARY"} {
		if strings.HasSuffix(name, suffix) {
			return "fake-key-for-" + name
		}
	}
	return ""
}

func noEnv(string) string { return "" }

// newTeamKey has the shared fake team-manager issue a key for a new team
// with limits, waits until the service TestMain started accepts it, and
// returns the team's ID and the key.
func newTeamKey(t *testing.T, limits teamLimits) (string, string) {
	t.Helper()
	issued, err := teamManager.issue("e2e-"+uuid.NewString()[:8], limits, nil)
	require.NoError(t, err)
	waitForKey(t, serviceURL, issued.plaintext)
	return issued.teamID, issued.plaintext
}

// waitForKey waits until the instance at baseURL accepts key: an empty
// body is refused with 400 once it does, 401 before.
func waitForKey(t *testing.T, baseURL, key string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return doAs(t, key, http.MethodPost, baseURL+"/v1/chat/completions", "{}").code == http.StatusBadRequest
	}, waitFor, tick, "%s accepts the key", baseURL)
}

// waitReady polls baseURL/ready until it answers 200, Run returns (on
// done), or startupWait passes.
func waitReady(baseURL string, done <-chan error) error {
	deadline := time.NewTimer(startupWait)
	defer deadline.Stop()
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for statusOf(baseURL+"/ready") != http.StatusOK {
		select {
		case err := <-done:
			return fmt.Errorf("%w: %w", errRunStopped, err)
		case <-deadline.C:
			return fmt.Errorf("no ready answer from %s within %s", baseURL, startupWait)
		case <-ticker.C:
		}
	}
	return nil
}

// statusOf is the status of GET url, or 0 when it cannot be reached.
func statusOf(url string) int {
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	if err != nil {
		return 0
	}
	response, err := testClient.Do(request)
	if err != nil {
		return 0
	}
	_ = response.Body.Close()
	return response.StatusCode
}

// startService runs another instance of the service, with the config at
// path, waits until it is ready, and stops it when the test ends, requiring
// a clean shutdown. It returns the base URL.
func startService(t *testing.T, port, path string, getenv func(string) string, logs io.Writer) string {
	t.Helper()
	baseURL, _ := runService(t, port, path, getenv, logs)
	return baseURL
}

// runService is startService, also returning the channel Run's result
// arrives on, for scenarios that watch the stop themselves.
func runService(
	t *testing.T, port, path string, getenv func(string) string, logs io.Writer,
) (string, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- main.Run(ctx, logs, []string{"-config", path}, getenv) }()
	baseURL := "http://127.0.0.1:" + port
	require.NoError(t, waitReady(baseURL, done))
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			assert.NoError(t, err, "Run returns nil after a clean shutdown")
		case <-time.After(waitFor):
			t.Error("Run did not stop after cancel")
		}
	})
	return baseURL, done
}

// shipped is the path of a profile's config file in the repository.
func shipped(profile string) string {
	return filepath.Join("..", "..", "resources", "config", "configuration-"+profile+".yaml")
}

// writeConfig writes a config file and returns its path.
func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "configuration-test.yaml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600)) //nolint:gosec // path is under t.TempDir()
	return path
}

// freePort returns a port nothing listens on, a different one each call. It
// stays below the ports the OS hands to outgoing connections (32768 and up
// on Linux, 49152 on Windows): one of those could be taken again before the
// caller listens on it.
func freePort(t *testing.T) string {
	t.Helper()
	var listenConfig net.ListenConfig
	for {
		port := strconv.Itoa(firstTestPort + int(portsTried.Add(1)))
		listener, err := listenConfig.Listen(t.Context(), "tcp", "127.0.0.1:"+port)
		if err != nil {
			require.NoError(t, t.Context().Err())
			continue // in use on this machine: try the next
		}
		require.NoError(t, listener.Close())
		return port
	}
}

// instance is how instanceConfig changes the shipped test profile; empty
// fields keep the profile's address.
type instance struct {
	port           string
	llmURL         string // both chain entries
	valkeyAddr     string
	teamManagerURL string
	usageLedgerURL string
}

// instanceConfig is the shipped test profile for another instance of the
// service, like a second replica behind the edge: the same Kafka, Valkey
// and neighbours as the service TestMain started, unless overridden.
func instanceConfig(t *testing.T, overrides instance) string {
	t.Helper()
	config := strings.ReplaceAll(testProfile, "port: "+testProfilePort, "port: "+overrides.port)
	for _, address := range []struct{ shipped, override string }{
		{"http://" + testProfileLLMAddr, overrides.llmURL},
		{"http://" + testProfileTeamManagerAddr, overrides.teamManagerURL},
		{"http://" + testProfileUsageLedgerAddr, overrides.usageLedgerURL},
		{"localhost:" + strconv.Itoa(testProfileValkeyPort), overrides.valkeyAddr},
	} {
		if address.override != "" {
			config = strings.ReplaceAll(config, address.shipped, address.override)
		}
	}
	return writeConfig(t, config)
}

// neighboursBlock is the config for the shared fake neighbours, Kafka and
// Valkey.
func neighboursBlock() string {
	return "internal_api:\n  service_token_env: SWITCHYARD_SERVICE_TOKEN\n" +
		"team_manager:\n  base_url: " + teamManager.URL() + "\n  service_token_env: SWITCHYARD_SERVICE_TOKEN\n" +
		"usage_ledger:\n  base_url: " + usageLedger.URL() + "\n  service_token_env: SWITCHYARD_SERVICE_TOKEN\n" +
		"kafka:\n  brokers: [" + kafkaBroker + "]\n" +
		"valkey:\n  addr: " + valkeyAddr + "\n  username: " + testutil.ValkeyUser + "\n  password_env: VALKEY_PASSWORD\n"
}

// gatewayConfig is a complete config: a model chain over the given
// providers (name, mock URL), in order, and the shared neighbours. The
// server block is last, so tests can add keys to it.
func gatewayConfig(port string, providers ...[2]string) string {
	var config strings.Builder
	config.WriteString("service:\n  name: llm-gateway-e2e\nrouting:\n  backoff_base: 1ms\n  backoff_max: 1ms\n")
	config.WriteString(neighboursBlock())
	config.WriteString("providers:\n")
	for _, p := range providers {
		config.WriteString("  - {name: " + p[0] + ", type: gemini, base_url: " + p[1] +
			", api_key_env: " + strings.ToUpper(strings.ReplaceAll(p[0], "-", "_")) + "_KEY}\n")
	}
	config.WriteString("model:\n  attempt_timeout: 5s\n  chain:\n")
	for _, p := range providers {
		config.WriteString("    - {provider: " + p[0] + ", model: gemini-3.6-flash}\n")
	}
	config.WriteString("server:\n  port: " + port + "\n  drain_timeout: 1s\n")
	return config.String()
}

// startFakeLLM serves the fake LLM provider (internal/mock/llm) on addr.
// The caller closes it.
func startFakeLLM(addr string) (*httptest.Server, error) {
	return serveOn(addr, llm.NewServer(llm.Config{}).Handler())
}

// startMock serves a fake LLM provider of the test's own, on a free port,
// until the test ends, and returns its base URL. Use it to inject faults
// without touching the provider TestMain started.
func startMock(t *testing.T) string {
	t.Helper()
	server, err := startFakeLLM("127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(server.Close)
	return server.URL
}

// addFault tells the fake provider at mockURL to fail.
func addFault(t *testing.T, mockURL, fault string) {
	t.Helper()
	response := do(t, http.MethodPost, mockURL+"/_mock/faults", fault)
	require.Less(t, response.code, 300, response.body)
}

// reply is an HTTP response, read in full.
type reply struct {
	code   int
	header http.Header
	body   string
}

// testClient is the e2e tests' HTTP client: a stuck call fails its test
// within requestTimeout instead of holding the suite until its deadline.
var testClient = &http.Client{Timeout: requestTimeout} //nolint:gochecknoglobals // shared, safe for concurrent use

// do sends a request with no key and reads the whole response. A
// connection error returns the zero reply, so eventual checks can poll
// with it.
func do(t *testing.T, method, url, body string) reply {
	t.Helper()
	return doAs(t, "", method, url, body)
}

// chat sends a chat completion request to the instance at baseURL as the
// team holding teamKey.
func chat(t *testing.T, baseURL, body string) reply {
	t.Helper()
	return doAs(t, teamKey, http.MethodPost, baseURL+"/v1/chat/completions", body)
}

// doAs sends a request with key as the bearer token (none if empty).
func doAs(t *testing.T, key, method, url, body string) reply {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	require.NoError(t, err)
	if key != "" {
		request.Header.Set("Authorization", "Bearer "+key)
	}
	response, err := testClient.Do(request)
	if err != nil {
		t.Logf("%s %s: %v", method, url, err)
		return reply{}
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return reply{code: response.StatusCode, header: response.Header, body: string(data)}
}

// events splits an SSE body into its data payloads.
func events(body string) []string {
	var data []string
	scanner := bufio.NewScanner(strings.NewReader(body))
	for scanner.Scan() {
		if payload, ok := strings.CutPrefix(scanner.Text(), "data: "); ok {
			data = append(data, payload)
		}
	}
	return data
}

func TestE2E_ShippedConfigsAreValid(t *testing.T) {
	t.Parallel()
	for _, profile := range []string{"local", "local-llm", "mock-llm"} {
		t.Run(profile, func(t *testing.T) {
			t.Parallel()
			content, err := os.ReadFile(shipped(profile))
			require.NoError(t, err)
			port := freePort(t)
			// Only the addresses change: the port (pprof off), Kafka, Valkey
			// and the neighbours, at their e2e fakes.
			portLine := regexp.MustCompile(`(?m)^(\s*port:).*$`)
			config := portLine.ReplaceAllString(string(content), "${1} "+port)
			debugLine := regexp.MustCompile(`(?m)^(\s*debug_port:).*$`) // profiles share 6060: off here
			config = debugLine.ReplaceAllString(config, "${1} 0")
			brokersLine := regexp.MustCompile(`(?m)^(\s*brokers:).*$`)
			config = brokersLine.ReplaceAllString(config, "${1} ["+kafkaBroker+"]")
			addrLine := regexp.MustCompile(`(?m)^(\s*addr:).*$`) // valkey.addr
			config = addrLine.ReplaceAllString(config, "${1} "+valkeyAddr)
			config = strings.ReplaceAll(config, "http://team-manager:8080", teamManager.URL())
			config = strings.ReplaceAll(config, "http://usage-ledger:8080", usageLedger.URL())
			startService(t, port, writeConfig(t, config), testEnv, io.Discard)
		})
	}
}

func TestE2E_LogsWithTheConfiguredName(t *testing.T) {
	t.Parallel()
	port := freePort(t)
	var logs bytes.Buffer
	config := gatewayConfig(port, [2]string{"gemini-primary", "http://127.0.0.1:1"})
	args := []string{"-config", writeConfig(t, config)}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- main.Run(ctx, &logs, args, testEnv) }()
	require.NoError(t, waitReady("http://127.0.0.1:"+port, done))
	cancel()
	require.NoError(t, <-done)

	first, _, _ := bytes.Cut(logs.Bytes(), []byte("\n")) // read only after Run returned
	var line map[string]any
	require.NoError(t, json.Unmarshal(first, &line))
	assert.Equal(t, "llm-gateway-e2e", line["service"])
	assert.Equal(t, "listening", line["msg"])
	assert.Equal(t, []any{"gemini-primary/gemini-3.6-flash"}, line["model_chain"])
	assert.NotContains(t, logs.String(), "fake-key", "provider keys are never logged")
	assert.NotContains(t, logs.String(), testServiceToken, "nor the service token")
}

func TestE2E_RejectsBadConfig(t *testing.T) {
	t.Parallel()
	valid := gatewayConfig("8080", [2]string{"gemini-primary", "http://127.0.0.1:1"})
	configFile := func(content string) []string { return []string{"-config", writeConfig(t, content)} }
	tests := map[string]struct {
		args    []string
		getenv  func(string) string
		wantErr string
	}{
		"missing file":    {args: []string{"-config", filepath.Join(t.TempDir(), "absent.yaml")}, wantErr: "read config"},
		"unknown key":     {args: configFile(valid + "  listen: :80\n"), wantErr: "listen"},
		"bad drain":       {args: configFile("server:\n  drain_timeout: -1s\n"), wantErr: "server.drain_timeout"},
		"bad header wait": {args: configFile("server:\n  read_header_timeout: -1s\n"), wantErr: "server.read_header_timeout"},
		"bad idle":        {args: configFile("server:\n  idle_timeout: -1s\n"), wantErr: "server.idle_timeout"},
		"bad delay":       {args: configFile("server:\n  shutdown_delay: -1s\n"), wantErr: "server.shutdown_delay"},
		"no port":         {args: configFile("server:\n  drain_timeout: 1s\n"), wantErr: "server.port"},
		"port too high":   {args: configFile("server:\n  port: 70000\n"), wantErr: "server.port"},
		"bad proxy CIDR":  {args: configFile("server:\n  trusted_proxies: [edge]\n"), wantErr: "server.trusted_proxies"},
		"no name":         {args: configFile("server:\n  port: 8080\n"), wantErr: "service.name"},
		"no model chain":  {args: configFile("service:\n  name: x\nserver:\n  port: 8080\n"), wantErr: "model: "},
		"bad level":       {args: configFile(valid + "log:\n  level: loud\n"), wantErr: "log.level"},
		"debug port is the API port": {
			args: configFile(valid + "  debug_port: 8080\n"), wantErr: "server.debug_port",
		},
		"bad traces URL": {
			args: configFile(valid + "telemetry:\n  traces_url: tempo:4318\n"), wantErr: "telemetry.traces_url",
		},
		"negative retries": {
			args: configFile(strings.Replace(valid, "routing:\n", "routing:\n  retries: -1\n", 1)), wantErr: "routing.retries",
		},
		"unknown provider in route": {
			args:    configFile(strings.Replace(valid, "provider: gemini-primary", "provider: ghost", 1)),
			wantErr: "model.chain[0]: provider ghost is not in providers",
		},
		"duplicate provider": {
			args:    configFile(strings.Replace(valid, "model:", "  - {name: gemini-primary, type: gemini}\nmodel:", 1)),
			wantErr: "gemini-primary is defined twice",
		},
		"invalid chain": {
			args:    configFile(strings.Replace(valid, "attempt_timeout: 5s", "attempt_timeout: 0s", 1)),
			wantErr: "attempt_timeout",
		},
		"unknown provider in an alias": {
			args: configFile(valid + "model_aliases:\n  smart:\n    attempt_timeout: 5s\n" +
				"    chain:\n      - {provider: ghost, model: x}\n"),
			wantErr: "model_aliases.smart.chain[0]: provider ghost is not in providers",
		},
		"alias without a chain": {
			args:    configFile(valid + "model_aliases:\n  smart:\n    attempt_timeout: 5s\n"),
			wantErr: "model_aliases.smart: entries: at least one entry is required",
		},
		"alias without a name": {
			args: configFile(valid + "model_aliases:\n  \"\":\n    attempt_timeout: 5s\n" +
				"    chain:\n      - {provider: gemini-primary, model: x}\n"),
			wantErr: "alias is required",
		},
		"unknown provider type": {
			args: configFile(strings.Replace(valid, "type: gemini", "type: palm", 1)), wantErr: "unknown provider type",
		},
		"no team-manager": {
			args:    configFile(strings.Replace(valid, "  base_url: "+teamManager.URL()+"\n", "", 1)),
			wantErr: "team_manager.base_url is required",
		},
		"team-manager URL without a scheme": {
			args:    configFile(strings.Replace(valid, teamManager.URL(), "team-manager:8080", 1)),
			wantErr: "team_manager.base_url",
		},
		"negative key poll": {
			args:    configFile(valid + "access:\n  keys_poll_interval: -1s\n"),
			wantErr: "access.keys_poll_interval must not be negative",
		},
		"negative replicas": {
			args:    configFile(valid + "budget:\n  gateway_replicas: -1\n"),
			wantErr: "budget.gateway_replicas must not be negative",
		},
		"no Kafka": {
			args:    configFile(strings.Replace(valid, "  brokers: ["+kafkaBroker+"]\n", "", 1)),
			wantErr: "kafka.brokers is required",
		},
		"missing key": {args: configFile(valid), getenv: noEnv, wantErr: "GEMINI_PRIMARY_KEY"},
		"missing service token": {
			args: configFile(valid), getenv: fakeKeys, wantErr: "SWITCHYARD_SERVICE_TOKEN",
		},
		"unknown flag":    {args: []string{"-port", "80"}, wantErr: "parse flags"},
		"stray argument":  {args: append(configFile(valid), "extra"), wantErr: "unexpected arguments"},
		"profile default": {args: nil, wantErr: "resources/config/configuration-local.yaml"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			getenv := tc.getenv
			if getenv == nil {
				getenv = testEnv
			}
			// A config that is valid by mistake would serve until stopped:
			// the timeout turns that into a failure, not a hang.
			ctx, cancel := context.WithTimeout(t.Context(), waitFor)
			defer cancel()
			err := main.Run(ctx, io.Discard, tc.args, getenv)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// TestE2E_ShutdownTurnsReadinessOffBeforeStopping: after shutdown starts,
// the service keeps serving for server.shutdown_delay with /ready at 503, so
// load balancers stop sending traffic before connections are refused; then
// Run returns nil.
func TestE2E_ShutdownTurnsReadinessOffBeforeStopping(t *testing.T) {
	t.Parallel()
	port := freePort(t)
	config := gatewayConfig(port, [2]string{"gemini-primary", "http://127.0.0.1:1"}) + "  shutdown_delay: 1s\n"
	args := []string{"-config", writeConfig(t, config)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- main.Run(ctx, io.Discard, args, testEnv) }()
	baseURL := "http://127.0.0.1:" + port
	require.NoError(t, waitReady(baseURL, done))

	cancel()
	require.Eventually(t, func() bool {
		return do(t, http.MethodGet, baseURL+"/ready", "").code == http.StatusServiceUnavailable
	}, waitFor, tick, "/ready turns 503 once shutdown starts")
	assert.Equal(t, http.StatusOK, do(t, http.MethodGet, baseURL+"/health", "").code, "still serving during the delay")

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(waitFor):
		t.Fatal("Run did not stop after the shutdown delay")
	}
	assert.Equal(t, 0, do(t, http.MethodGet, baseURL+"/health", "").code, "connections are refused after shutdown")
}

// TestE2E_ServesItsDocs: the OpenAPI spec and the Swagger UI that loads it.
func TestE2E_ServesItsDocs(t *testing.T) {
	t.Parallel()
	spec := do(t, http.MethodGet, serviceURL+"/openapi.yaml", "")
	require.Equal(t, http.StatusOK, spec.code)
	assert.Equal(t, "application/yaml", spec.header.Get("Content-Type"))
	assert.Contains(t, spec.body, "/v1/chat/completions")
	docs := do(t, http.MethodGet, serviceURL+"/docs", "")
	require.Equal(t, http.StatusOK, docs.code)
	assert.Contains(t, docs.body, `url: "/openapi.yaml"`, "Swagger UI loads the spec")
}

// TestScenario_GracefulShutdownDropsNothing: an instance stopped while 20
// calls are in flight (5 of them streams) finishes every one: each gets its
// answer, each stream ends with [DONE], and each call's usage event is on
// Kafka for usage-ledger exactly once.
func TestScenario_GracefulShutdownDropsNothing(t *testing.T) {
	t.Parallel()
	const calls, streams = 20, 5
	slow := startMock(t)
	addFault(t, slow, `{"delay_ms":500}`) // every answer takes half a second
	port := freePort(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	args := []string{"-config", instanceConfig(t, instance{port: port, llmURL: slow})}
	go func() { done <- main.Run(ctx, io.Discard, args, testEnv) }()
	replica := "http://127.0.0.1:" + port
	require.NoError(t, waitReady(replica, done))
	_, key := newTeamKey(t, teamLimits{rps: 1000, burst: 1000, budgetMicros: 1_000_000})
	waitForKey(t, replica, key)

	answers := make([]reply, calls)
	var wg sync.WaitGroup
	for i := range calls {
		body := chatRequest
		if i < streams {
			body = streamRequest
		}
		wg.Go(func() { answers[i] = doAs(t, key, http.MethodPost, replica+"/v1/chat/completions", body) })
	}
	require.Eventually(t, func() bool {
		return strings.Contains(do(t, http.MethodGet, slow+"/_mock/requests", "").body, `"count":20`)
	}, waitFor, tick, "every call is in flight")
	cancel() // stop the instance: SIGTERM in production
	wg.Wait()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(waitFor):
		t.Fatal("the instance did not stop")
	}

	ids := make([]string, 0, calls)
	for i, answer := range answers {
		require.Equal(t, http.StatusOK, answer.code, "call %d: %s", i, answer.body)
		if i < streams {
			data := events(answer.body)
			assert.Equal(t, "[DONE]", data[len(data)-1], "stream %d ends cleanly", i)
		}
		ids = append(ids, answer.header.Get("X-Request-ID"))
	}
	published := usageEventCounts(t, ids...)
	for _, id := range ids {
		assert.Equal(t, 1, published[id], "the usage event of %s is published exactly once", id)
	}
}

// ---- Neighbour fakes --------------------------------------------------------
//
// Fakes of the gateway's two neighbours, team-manager and usage-ledger: real
// HTTP servers answering their internal APIs in the shapes of the contracts
// (resources/contracts/http), so the gateway's own clients are exercised
// end to end. The fake team-manager also publishes tenancy events to Kafka,
// as the real one does through its outbox, so the gateway reloads its keys
// at once.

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

// setBudget changes the monthly budget of teamID (0 for none) and publishes
// team.budget_changed.
func (f *fakeTeamManager) setBudget(teamID string, budgetMicros int64) error {
	f.mu.Lock()
	for keyID, credential := range f.credentials {
		if credential.Team.ID == teamID {
			credential.Team.BudgetMicros = budgetMicros
			f.credentials[keyID] = credential
		}
	}
	f.mu.Unlock()
	return f.publish(teamID, map[string]any{"type": "team.budget_changed", "budget_micros": budgetMicros})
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
