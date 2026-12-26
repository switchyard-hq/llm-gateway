# syntax=docker/dockerfile:1
#
# The llm-gateway image: the cmd/llm-gateway binary on distroless.
#
#   make docker                      build it (fails over the size budget)
#   docker build --target tests .    unit tests with the race detector
#   docker build --target mock-llm . the mock provider, for stacks with no API key
#
# Staying small: a static, stripped binary (CGO_ENABLED=0, -s -w) on a base
# with no shell or package manager; only the binary and the configs are
# copied in. Add nothing else to the run stage.

ARG GO_VERSION=1.27

# ---- build: compile a static binary ----------------------------------------
FROM golang:${GO_VERSION} AS build
WORKDIR /src
# Modules first: this layer is reused until go.mod or go.sum change.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/llm-gateway ./cmd/llm-gateway

# ---- tests (only with --target tests): this image has a C compiler for -race
FROM build AS tests
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=1 go test -race -cover ./...

# ---- mock-llm (only with --target mock-llm): the mock provider on its own --
FROM build AS mock-llm-build
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/mock-llm ./cmd/mock-llm

FROM gcr.io/distroless/static-debian12:nonroot AS mock-llm
COPY --from=mock-llm-build /out/mock-llm /app/mock-llm
USER nonroot:nonroot
EXPOSE 8090
ENTRYPOINT ["/app/mock-llm"]

# ---- run: the final image, non-root -----------------------------------------
FROM gcr.io/distroless/static-debian12:nonroot AS run
WORKDIR /app
COPY --from=build /out/llm-gateway ./llm-gateway
# PROFILE (default local) picks resources/config/configuration-<profile>.yaml.
COPY resources/config/ ./resources/config/
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/app/llm-gateway"]
