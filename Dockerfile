# Static musl build → FROM scratch (CA roots + non-root user only).
#
#   docker build -t kafko-rs .
#   podman build -t kafko-rs .
#
# Multi-arch: docker buildx build --platform linux/amd64,linux/arm64 -t kafko-rs .

FROM docker.io/library/rust:1-alpine AS build
RUN apk add --no-cache musl-dev ca-certificates
WORKDIR /src
ARG KAFKO_VERSION
ARG KAFKO_COMMIT
ARG KAFKO_BUILD_DATE
ENV KAFKO_VERSION=${KAFKO_VERSION} KAFKO_COMMIT=${KAFKO_COMMIT} KAFKO_BUILD_DATE=${KAFKO_BUILD_DATE}
# Cache dependencies separately from sources.
COPY Cargo.toml Cargo.lock build.rs ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs && touch src/lib.rs \
 && cargo build --release --locked \
 && rm -rf src target/release/deps/kafko* target/release/.fingerprint/kafko*
COPY src ./src
RUN cargo build --release --locked && cp target/release/kafko-rs /kafko-rs

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /kafko-rs /kafko-rs
USER 65532:65532
ENTRYPOINT ["/kafko-rs"]
