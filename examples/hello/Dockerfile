# Build from the repository root: docker build -f examples/hello/Dockerfile -t hello:dev .
FROM --platform=$BUILDPLATFORM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY examples/hello ./examples/hello
ARG TARGETOS TARGETARCH
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags "-s -w" -o /out/hello ./examples/hello

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/hello /hello
USER 65532:65532
ENTRYPOINT ["/hello"]
