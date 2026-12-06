# ==============================================================================
# Xcelerator BFF v2.0.0 — Multi-Stage Dockerfile
# ==============================================================================
#
# Environment variables (all optional, with defaults):
#   PORT                    — Listen port (default: 8081)
#   BACKEND_URL             — PeacockXTR base URL (default: http://peacock-app:8080)
#   XTR_BASE_URL            — Alias for BACKEND_URL
#   PUBLIC_STORAGE_BASE_URL — Base URL prefix for public MinIO objects (default: empty)
#   BFF_GATEWAY_SECRET      — Shared secret with APISIX X-Gateway-Secret (default: empty)
#   MEMBERSHIP_CACHE_TTL_SEC— In-memory membership cache TTL in seconds (default: 15)
#   UPSTREAM_TIMEOUT_SEC    — Upstream HTTP client timeout in seconds (default: 15)
# ==============================================================================

# ── Stage 1: Build ────────────────────────────────────────────────────────────
FROM golang:1.23-alpine AS builder

RUN apk add --no-cache git ca-certificates tzdata

WORKDIR /app

COPY go.mod go.sum* ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -ldflags="-s -w" \
    -o /app/xcellator \
    .

# ── Stage 2: Production ──────────────────────────────────────────────────────
FROM alpine:3.19

RUN apk add --no-cache ca-certificates tzdata

RUN addgroup -g 1001 -S appgroup && \
    adduser -u 1001 -S appuser -G appgroup

WORKDIR /app

COPY --from=builder /app/xcellator .
RUN chown -R appuser:appgroup /app

USER appuser

EXPOSE 8081

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD wget -qO- http://127.0.0.1:8081/health || exit 1

ENTRYPOINT ["./xcellator"]
