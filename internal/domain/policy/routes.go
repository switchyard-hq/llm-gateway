package policy

// Routes are the routes a request can take: the one its model field names,
// or Default.
type Routes struct {
	Default Route
	Aliases map[string]Route // by the name clients send, e.g. "smart"
}

// For returns the route for the model a request names. A name that is no
// alias takes Default, so clients that send a provider's own model name
// (as OpenAI SDKs require) still get an answer.
func (r Routes) For(model string) Route {
	if route, ok := r.Aliases[model]; ok {
		return route
	}
	return r.Default
}
