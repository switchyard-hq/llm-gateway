// Package tenancy is what the gateway knows of teams and their API keys:
// a team's rate limit, and how a key is identified without storing it.
// team-manager owns teams and keys; the gateway only reads them, from its
// key snapshot.
package tenancy

import (
	"crypto/sha256"
	"encoding/hex"
)

// Limits is a team's rate limit: a token bucket refilled at RPS requests
// per second, holding at most Burst.
type Limits struct {
	RPS   int
	Burst int
}

// HashKey is how a key is known: its SHA-256, hex encoded, as team-manager
// stores it. Keys carry 256 random bits, so a fast hash is enough.
func HashKey(plaintext string) string {
	sum := sha256.Sum256([]byte(plaintext))
	return hex.EncodeToString(sum[:])
}
