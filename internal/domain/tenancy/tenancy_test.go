package tenancy_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/switchyard-hq/llm-gateway/internal/domain/tenancy"
)

func TestHashKey_IsTheHexSHA256(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", tenancy.HashKey("abc"))
	assert.Len(t, tenancy.HashKey("sk-sy-anything"), 64)
}
