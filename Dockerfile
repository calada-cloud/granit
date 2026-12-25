FROM rust:1.100.1-trixie@sha256:df62ac7989cb1de3fe91497ed50fdb5148534baafcb75bdabef0a5f7b965f7a2 AS chef

WORKDIR /usr/local/src/granit

RUN cargo install cargo-chef --version 0.1.77 --locked

FROM chef AS planner

COPY . .
RUN cargo chef prepare --recipe-path recipe.json --bin granit

FROM chef AS builder

COPY --from=planner /usr/local/src/granit/recipe.json recipe.json
RUN cargo chef cook --release --locked --recipe-path recipe.json --bin granit

COPY . .
RUN cargo build --release --locked --bin granit

FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd AS runtime

WORKDIR /

COPY --from=builder /usr/local/src/granit/target/release/granit /usr/local/bin/

USER 65532:65532

ENTRYPOINT ["granit"]
