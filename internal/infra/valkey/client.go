package valkey

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/switchyard-hq/go-service-kit/secret"
)

// Valkey sits on every gateway request, so a slow or dead server must fail
// fast: callers then fall back (the rate limit fails open, budgets spend
// from the local share) instead of holding the request.
const (
	dialTimeout = 500 * time.Millisecond
	ioTimeout   = 250 * time.Millisecond
	maxRetries  = 1
)

// Server is where Valkey is and who the service logs in as.
type Server struct {
	Addr     string // host:port
	Username string // ACL user; empty for the default user
	Password secret.Value
}

// Open connects to Valkey (it speaks the Redis protocol, so the Redis
// client is used) and checks it answers. Close the client when done.
func Open(ctx context.Context, server Server) (*redis.Client, error) {
	client := redis.NewClient(&redis.Options{
		Addr:         server.Addr,
		Username:     server.Username,
		Password:     server.Password.Reveal(),
		DialTimeout:  dialTimeout,
		ReadTimeout:  ioTimeout,
		WriteTimeout: ioTimeout,
		MaxRetries:   maxRetries,
	})
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("ping valkey at %s: %w", server.Addr, err)
	}
	return client, nil
}
