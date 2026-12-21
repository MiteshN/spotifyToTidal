# Watches Spotify and keeps Tidal the same. Sign-ins and everything it remembers are in /data.

FROM rust:1-alpine AS build
WORKDIR /app
RUN apk add --no-cache musl-dev
# The libraries first, so that a change to the program does not build them again.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs && touch src/lib.rs \
 && cargo build --release --locked && rm -r src
COPY src ./src
RUN touch src/main.rs src/lib.rs && cargo build --release --locked

FROM alpine:3
COPY --from=build /app/target/release/spotify-to-tidal /usr/local/bin/
ENV DATA_DIR=/data
# Writable for any user, so the container also runs as TrueNAS's "apps" user (568).
RUN mkdir /data && chmod 1777 /data
WORKDIR /data
VOLUME ["/data"]
USER 1000
# Changes are saved as they are made, so there is nothing to finish when stopped.
STOPSIGNAL SIGKILL
CMD ["spotify-to-tidal", "watch"]
