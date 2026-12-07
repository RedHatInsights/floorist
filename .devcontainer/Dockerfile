FROM mcr.microsoft.com/devcontainers/go:1-1.25-bookworm
RUN rm -f /etc/apt/sources.list.d/yarn.list; apt-get update && apt-get install -y libpq-dev postgresql-client jq && rm -rf /var/lib/apt/lists/*
RUN curl -s https://raw.githubusercontent.com/k3d-io/k3d/main/install.sh | bash
ARG K9S_VERSION=v0.50.4
RUN curl -sL https://github.com/derailed/k9s/releases/download/${K9S_VERSION}/k9s_Linux_amd64.tar.gz | tar xz -C /usr/local/bin k9s && chmod +x /usr/local/bin/k9s
