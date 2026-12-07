# Build Go binaries (operator + exporter) — single image per docs/spec/SPEC_DETAILED.md:F
FROM registry.access.redhat.com/ubi9/go-toolset:1.25 AS builder
ARG TARGETARCH
USER 0
ENV CGO_ENABLED=0 GOFIPS140=v1.0.0 GOTOOLCHAIN=local
WORKDIR /workspace
COPY go.mod go.sum ./
RUN go mod download
COPY api/ api/
COPY cmd/ cmd/
COPY internal/ internal/
RUN GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} go build -a -tags no_openssl -o /tmp/operator ./cmd/main.go
RUN GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} go build -a -tags no_openssl -o /tmp/exporter ./cmd/exporter

FROM registry.access.redhat.com/ubi9/ubi-micro:9.8
COPY --from=builder /tmp/operator /manager
COPY --from=builder /tmp/operator /operator
COPY --from=builder /tmp/exporter /exporter
USER 65532:65532
ENTRYPOINT ["/operator"]
