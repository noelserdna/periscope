# periscope: static musl binary in a scratch image. Reproducible: pinned base image, --locked, fixed
# SOURCE_DATE_EPOCH, remapped paths, no build timestamps; two clean builds give the same SHA-256 (CI checks it).
#   docker build -t periscope:0.2.1 .
#   docker run -d --network host -v $PWD/config.json:/config/config.json:ro -v $PWD/data:/config/data periscope:0.2.1
# (data/ must be writable by uid 10001, the user of the image; or add --user $(id -u):$(id -g))
# Extract the binary: docker build --target export --output type=local,dest=out .
ARG RUST_IMAGE=rust:1.92-alpine@sha256:f6c22e0a256c05d44fca23bf530120b5d4a6249a393734884281ca80782329bc
FROM ${RUST_IMAGE} AS build
RUN apk add --no-cache musl-dev gcc make perl
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
ENV SOURCE_DATE_EPOCH=1798243200 \
    CARGO_INCREMENTAL=0 \
    CARGO_TERM_COLOR=never \
    RUSTFLAGS="-C target-feature=+crt-static --remap-path-prefix=/src=periscope --remap-path-prefix=/usr/local/cargo=cargo --remap-path-prefix=/usr/local/rustup=rustup"
# CARGO_ARGS="--features mimalloc" builds with mimalloc (faster under load, keeps far more memory: see Cargo.toml)
ARG CARGO_ARGS=
RUN cargo build --release --locked --target x86_64-unknown-linux-musl $CARGO_ARGS \
 && cp target/x86_64-unknown-linux-musl/release/periscope /periscope \
 && sha256sum /periscope

FROM scratch AS export
COPY --from=build /periscope /periscope

FROM scratch
COPY --from=build /periscope /periscope
# CA roots are not needed: the node is reached over plain HTTP on localhost, and the public Gateway (cross-check) over
# HTTPS with ureq's bundled webpki roots.
USER 10001:10001
WORKDIR /config
HEALTHCHECK --interval=15s --timeout=6s --start-period=60s --retries=3 CMD ["/periscope", "--healthcheck"]
ENTRYPOINT ["/periscope"]
CMD ["/config/config.json"]
