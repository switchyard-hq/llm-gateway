// Package valkeytest starts a real Valkey for integration and e2e tests, with
// the access rules of the deployed one. Import it from tests only.
package valkeytest

import (
	"context"
	"fmt"
	"time"

	"github.com/switchyard-hq/go-service-kit/containertest"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	// User is the ACL user the service logs in as; it may only touch the
	// keys the gateway owns, as in deploy/valkey/users.acl.
	User = "switchyard"
	// image is kept in step with the switchyard-platform repo's deploy/compose.yaml.
	image = "valkey/valkey:9-alpine"
	// startTimeout bounds how long Valkey may take to come up.
	startTimeout = time.Minute
)

// Start starts Valkey on localhost:port (0 picks a free one), with the
// default user off and User logging in with password.
func Start(ctx context.Context, port int, password string) (*containertest.Server, error) {
	server, err := containertest.Start(ctx, port, func(port string) testcontainers.ContainerRequest {
		return testcontainers.ContainerRequest{
			Image: image,
			Cmd: []string{
				"valkey-server", "--port", port, "--save", "", "--appendonly", "no",
				"--user", "default", "off",
				"--user", User, "on", ">" + password, "~ratelimit:*", "~spend:*",
				"-@all", "+@read", "+@write", "+@scripting", "+@connection",
			},
			WaitingFor: wait.ForLog("Ready to accept connections").WithStartupTimeout(startTimeout),
		}
	})
	if err != nil {
		return nil, fmt.Errorf("start valkey: %w", err)
	}
	return server, nil
}
