# Build stage
FROM golang:1.25.6-alpine3.23 AS builder

# Install git and ca-certificates (needed for fetching dependencies)
RUN apk add --no-cache git ca-certificates tzdata

# Set working directory
WORKDIR /app

# Copy .netrc for private repository access
COPY .netrc /root/.netrc
RUN chmod 600 /root/.netrc

# Copy go mod files
COPY go.mod go.sum ./

# Download dependencies
RUN go mod download

# Copy source code
COPY . .

# Build the application
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /app/bin/vihi-booking-service ./cmd/server

# Migrate stage - get golang-migrate binary
FROM migrate/migrate:v4.19.1 AS migrate

# Final stage
FROM alpine:3.23

# Install ca-certificates for HTTPS requests
RUN apk --no-cache add ca-certificates tzdata

# Create non-root user
RUN addgroup -g 1001 -S vihi && \
    adduser -u 1001 -S vihi -G vihi

# Set working directory
WORKDIR /app

# Copy binary from builder
COPY --from=builder /app/bin/vihi-booking-service .

# Copy migrations (for running migrations)
COPY --from=builder /app/migrations ./migrations

# Payment rail migrations (own database vihi_payment_db) + the init-container
# script that applies them. The booking set runs via the shared gitops
# /scripts/migrate.sh against /app/migrations; the payment set runs via
# /app/scripts/migrate-payment.sh in a second migrate init container.
COPY --from=builder /app/payment-migrations ./payment-migrations
COPY --from=builder /app/scripts/migrate-payment.sh ./scripts/migrate-payment.sh

# Copy migrate binary for init container usage
COPY --from=migrate /usr/local/bin/migrate /usr/local/bin/migrate

# Change ownership to non-root user
RUN chown -R vihi:vihi /app

# Switch to non-root user
USER vihi

# Expose port
EXPOSE 8011

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD wget --no-verbose --tries=1 --spider http://localhost:8011/health || exit 1

# Run the application
ENTRYPOINT ["./vihi-booking-service"]
