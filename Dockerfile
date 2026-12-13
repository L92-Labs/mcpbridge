# Static musl build — final image is scratch + CA certs (~6 MB total).
FROM rust:alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
# An explicit target keeps static linking off host tools such as proc macros.
RUN target="$(rustc -vV | sed -n 's/^host: //p')" && \
    RUSTFLAGS="-C target-feature=+crt-static" cargo build --release --locked --target "$target" --bin mcpbridge && \
    cp "target/$target/release/mcpbridge" /mcpbridge

FROM scratch
COPY --from=build /mcpbridge /mcpbridge
# The wrapped MCP servers need their own runtimes (npx/uvx/...), so most real
# deployments use Dockerfile.uvx or mount a runtime into this image.
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
ENTRYPOINT ["/mcpbridge"]
