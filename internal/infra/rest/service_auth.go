package rest

import (
	"net/http"

	"github.com/switchyard-hq/go-service-kit/httpapi"
)

// pathKeyID is the path parameter naming the key an internal call is for.
const pathKeyID = "key_id"

// ServiceAuth guards the internal API, for other Switchyard services: they
// send "Authorization: Bearer <service token>" and name the key they call
// for by its ID, in the path. The call then counts as that key's own.
type ServiceAuth struct {
	token *httpapi.ServiceAuth
	keys  *KeyAuth
}

// NewServiceAuth returns the guard that checks token, then finds the key in keys.
func NewServiceAuth(token *httpapi.ServiceAuth, keys *KeyAuth) *ServiceAuth {
	return &ServiceAuth{token: token, keys: keys}
}

// guard lets a request through to next only with the service token, for an
// active key.
func (a *ServiceAuth) guard(next http.HandlerFunc) http.HandlerFunc {
	return a.token.Guard(writeError, func(w http.ResponseWriter, r *http.Request) {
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
	})
}
