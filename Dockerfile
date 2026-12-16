# syntax=docker/dockerfile:1

# The library is a sibling repository: it comes from the `library` build context (see compose.yaml).
FROM rust:1.100-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends libsqlite3-dev
WORKDIR /src
COPY --from=library Cargo.toml /src/manax-library/
COPY --from=library src /src/manax-library/src
COPY --from=library sources /src/manax-library/sources
COPY Cargo.toml Cargo.lock /src/manax-backup/
COPY src /src/manax-backup/src
COPY migrations /src/manax-backup/migrations
# Benchmarks stay out of the image, but Cargo refuses a manifest whose targets are missing: an empty stand-in.
RUN mkdir manax-library/benches && touch manax-library/benches/library.rs
RUN cargo build --release --locked --manifest-path manax-backup/Cargo.toml

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends libsqlite3-0 && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/manax-backup/target/release/manax-backup /usr/local/bin/
# The copy, its index, the key, the certificate and the logs live in the volume.
ENV MANAX_BACKUP_DIR=/backup
RUN mkdir /backup && chown 1654:1654 /backup
USER 1654:1654
EXPOSE 8443
VOLUME /backup
ENTRYPOINT ["manax-backup"]
