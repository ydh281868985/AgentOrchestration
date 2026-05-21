# Multi-architecture Docker build with architecture validation
# Fix for Issue #865

FROM --platform=$BUILDPLATFORM python:3.11-slim AS builder
ARG TARGETARCH
RUN echo "Building for architecture: $TARGETARCH"

# Architecture-specific validation
COPY scripts/validate-arch.sh /usr/local/bin/
RUN chmod +x /usr/local/bin/validate-arch.sh && /usr/local/bin/validate-arch.sh "$TARGETARCH"

FROM python:3.11-slim
ARG TARGETARCH
LABEL org.opencontainers.image.architecture=$TARGETARCH

# Validate architecture before copying artifacts
RUN case "$TARGETARCH" in \
      amd64|arm64) echo "✅ Supported: $TARGETARCH" ;; \
      *) echo "❌ Unsupported architecture: $TARGETARCH"; exit 1 ;; \
    esac

COPY --from=builder /usr/local/lib/python3.11/site-packages /usr/local/lib/python3.11/site-packages
COPY . /app
WORKDIR /app

HEALTHCHECK --interval=30s --timeout=3s CMD python -c "import platform; print(platform.machine())"
CMD ["python", "-m", "src.cli.main"]
