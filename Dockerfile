# Builds both binaries of the FloorPlan operator into a single image: the controller
# manager (/manager) and the dump exporter (/exporter).
FROM registry.access.redhat.com/ubi10/go-toolset:1.26 AS builder
ARG TARGETOS=linux
ARG TARGETARCH
USER 0
# GOFIPS140=v1.0.0 selects Go's native FIPS 140-3 module; it is a build setting, so the
# claim is verified by `make verify-fips`, which compiles and runs a test inside this
# stage that reads the module version out of the binary. Removing the setting makes that
# target fail. Whether a pod then runs in FIPS mode is decided at run time by the node.
ENV CGO_ENABLED=0 GOFIPS140=v1.0.0 GOTOOLCHAIN=local
WORKDIR /workspace
COPY go.mod go.sum ./
RUN go mod download
COPY api/ api/
COPY cmd/ cmd/
COPY internal/ internal/
RUN GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -a -tags no_openssl \
      -trimpath -ldflags="-s -w" -o /tmp/manager ./cmd/main.go
RUN GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -a -tags no_openssl \
      -trimpath -ldflags="-s -w" -o /tmp/exporter ./cmd/exporter

FROM registry.access.redhat.com/ubi10/ubi-micro:10.3
COPY --from=builder /tmp/manager /manager
COPY --from=builder /tmp/exporter /exporter
USER 65532:65532

# The controller manager is the image's default command, following the operator
# convention. The exporter is never the default: the operator invokes it explicitly as
# `command: ["/exporter"]` in the dump Jobs it creates.
ENTRYPOINT ["/manager"]
