# syntax=docker/dockerfile:1

# ---- build ------------------------------------------------------------------
FROM --platform=$BUILDPLATFORM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
ARG TARGETOS TARGETARCH
ARG VERSION=dev
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/shipyard ./cmd/shipyard

# ---- ansible variant: shipyard + ansible-core + pywinrm ---------------------
# docker build --target ansible -t shipyard:ansible .
FROM python:3.13-slim AS ansible
RUN pip install --no-cache-dir "ansible-core>=2.17,<2.20" "pywinrm>=0.5" \
    && ansible-galaxy collection install ansible.windows community.windows microsoft.iis \
       -p /usr/share/ansible/collections \
    && useradd --uid 65532 --create-home nonroot
COPY --from=build /out/shipyard /usr/local/bin/shipyard
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/shipyard"]

# ---- default: static binary on distroless, non-root -------------------------
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/shipyard /usr/local/bin/shipyard
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/shipyard"]
