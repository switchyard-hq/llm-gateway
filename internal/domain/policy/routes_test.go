package policy_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/switchyard-hq/llm-gateway/internal/domain/policy"
)

func TestRoutes_For(t *testing.T) {
	t.Parallel()
	routes := policy.Routes{
		Default: policy.Route{Alias: "model"},
		Aliases: map[string]policy.Route{"smart": {Alias: "smart"}},
	}
	tests := map[string]struct{ model, want string }{
		"an alias takes its own route":               {model: "smart", want: "smart"},
		"no model takes the default":                 {model: "", want: "model"},
		"an unknown model takes the default":         {model: "gpt-4o", want: "model"},
		"aliases are matched exactly, case included": {model: "Smart", want: "model"},
	}
	for name, testCase := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, testCase.want, routes.For(testCase.model).Alias)
		})
	}
}

func TestRoutes_ForWithoutAliases(t *testing.T) {
	t.Parallel()
	routes := policy.Routes{Default: policy.Route{Alias: "model"}}
	assert.Equal(t, "model", routes.For("smart").Alias)
}
