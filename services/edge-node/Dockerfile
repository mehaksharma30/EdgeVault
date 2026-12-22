FROM rust:1.100-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release

FROM debian:bookworm-slim
RUN useradd --system --uid 10001 edgevault
COPY --from=build /src/target/release/edgevault-node /usr/local/bin/edgevault-node
USER edgevault
ENTRYPOINT ["/usr/local/bin/edgevault-node"]
