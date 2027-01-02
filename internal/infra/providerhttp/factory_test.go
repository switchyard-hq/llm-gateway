package providerhttp

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
)

const fakeType = "fake"

// fakeProvider records the config and client it was built with.
type fakeProvider struct {
	config Config
	client *http.Client
}

func (f *fakeProvider) Name() string { return f.config.Name }

func (f *fakeProvider) Chat(context.Context, chat.Request) (chat.Response, error) {
	return chat.Response{}, nil
}

func (f *fakeProvider) Stream(context.Context, chat.Request) (<-chan chat.Chunk, error) {
	return nil, nil //nolint:nilnil // the factory tests never stream
}

func newFake(config Config, client *http.Client) (provider.Provider, error) {
	return &fakeProvider{config: config, client: client}, nil
}

func TestFactory_WrapsConstructorError(t *testing.T) {
	t.Parallel()
	errNoKey := errors.New("api key is required")
	factory := NewFactory()
	Register(factory, fakeType, func(Config, *http.Client) (provider.Provider, error) { return nil, errNoKey })

	_, err := factory.Build(Config{Name: "fake-primary", Type: fakeType}, &http.Client{})

	require.ErrorIs(t, err, errNoKey)
	require.ErrorContains(t, err, "fake-primary")
}

func TestFactory_DuplicateRegisterPanics(t *testing.T) {
	t.Parallel()
	factory := NewFactory()
	Register(factory, fakeType, newFake)

	assert.PanicsWithValue(t, `provider type "fake" registered twice`, func() {
		Register(factory, fakeType, newFake)
	})
}
