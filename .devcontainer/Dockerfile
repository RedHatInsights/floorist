FROM mcr.microsoft.com/devcontainers/go:1.25-bookworm

# libpq is not needed by the Go code (pgx is pure Go) but psql is: it is the fastest way to
# inspect the database a dump reads from.
RUN rm -f /etc/apt/sources.list.d/yarn.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends libpq-dev postgresql-client jq \
 && rm -rf /var/lib/apt/lists/*

# kind, not k3d: `make kind-create` and CI both drive the e2e cluster through kind, and a
# second cluster tool would only diverge from them. The version matches the Makefile.
ARG KIND_VERSION=v0.32.0
RUN curl -sSLo /usr/local/bin/kind \
      "https://kind.sigs.k8s.io/dl/${KIND_VERSION}/kind-linux-$(dpkg --print-architecture)" \
 && chmod +x /usr/local/bin/kind

# k9s ships per-architecture tarballs; the devcontainer also runs on arm64 hosts.
ARG K9S_VERSION=v0.50.4
RUN arch="$(dpkg --print-architecture)"; \
    case "$arch" in \
      amd64) k9sArch=amd64 ;; \
      arm64) k9sArch=arm64 ;; \
      *) echo "unsupported architecture: $arch" >&2; exit 1 ;; \
    esac; \
    curl -sSL "https://github.com/derailed/k9s/releases/download/${K9S_VERSION}/k9s_Linux_${k9sArch}.tar.gz" \
      | tar xz -C /usr/local/bin k9s \
 && chmod +x /usr/local/bin/k9s
