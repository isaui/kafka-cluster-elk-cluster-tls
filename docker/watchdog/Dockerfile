FROM alpine:latest

# Install dependencies
RUN apk add --no-cache \
    curl \
    jq \
    bash \
    && rm -rf /var/cache/apk/*

# Create non-root user
RUN addgroup -g 1000 watchdog && \
    adduser -D -u 1000 -G watchdog watchdog

# Set working directory
WORKDIR /app

# Switch to non-root user
USER watchdog

# Default command
CMD ["/bin/bash"]
