# Static musl build — final image is scratch + CA certs (~6 MB total).
FROM rust:alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
ENV RUSTFLAGS="-C target-feature=+crt-static"
RUN cargo build --release --locked --bin mcpbridge

FROM scratch
COPY --from=build /src/target/release/mcpbridge /mcpbridge
# The wrapped MCP servers need their own runtimes (npx/uvx/...), so most real
# deployments use Dockerfile.uvx or mount a runtime into this image.
COPY --from=alpine:3.20 /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
ENTRYPOINT ["/mcpbridge"]
