package rest

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/switchyard-hq/llm-gateway/internal/platform"
)

// pathKeyID is the path parameter naming the key an internal call is for.
const pathKeyID = "key_id"

// ServiceAuth guards the internal API, for other Switchyard services: they
// send "Authorization: Bearer <service token>" and name the key they call
// for by its ID, in the path. The call then counts as that key's own.
type ServiceAuth struct {
	tokenHash [sha256.Size]byte
	keys      *KeyAuth
}

// NewServiceAuth returns the guard that accepts token, over the keys of keys.
func NewServiceAuth(token platform.Secret, keys *KeyAuth) *ServiceAuth {
	return &ServiceAuth{tokenHash: sha256.Sum256([]byte(token.Reveal())), keys: keys}
}

// guard lets a request through to next only with the service token, for an
// active key.
func (a *ServiceAuth) guard(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		given, isBearer := strings.CutPrefix(r.Header.Get("Authorization"), bearerPrefix)
		givenHash := sha256.Sum256([]byte(given)) // equal lengths, so the comparison's time tells nothing
		if !isBearer || subtle.ConstantTimeCompare(givenHash[:], a.tokenHash[:]) != 1 {
			writeError(w, http.StatusUnauthorized, codeInvalidServiceToken, "a valid service token is required")
			return
		}
		snapshot, loaded := a.keys.loaded(w)
		if !loaded {
			return
		}
		caller, err := snapshot.CallerByKeyID(r.PathValue(pathKeyID), a.keys.now())
		if err != nil {
			writeError(w, http.StatusForbidden, codeKeyNotActive, "no active API key has this ID")
			return
		}
		serveAs(caller, next, w, r)
	}
}
