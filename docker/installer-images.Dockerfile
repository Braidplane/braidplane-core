# syntax=docker/dockerfile:1
ARG EDGE_BASE
ARG POSTGRES_BASE

FROM golang:1.26.11-bookworm@sha256:dc40a13b61304647ed7e5d581d246b86413dfc29d63c6d018310feb93cd98fc0 AS caddy-build
ENV CGO_ENABLED=0 GOWORK=off GOTOOLCHAIN=local
# Keep the released Caddy code and apply the fixed versions from upstream PR 8368.
RUN go run github.com/caddyserver/xcaddy/cmd/xcaddy@v0.4.7 \
        build v2.11.9 --output /out/caddy \
        --replace golang.org/x/net=golang.org/x/net@v0.62.0 \
        --replace github.com/klauspost/compress=github.com/klauspost/compress@v1.20.3 \
    && go version -m /out/caddy > /out/caddy.buildinfo \
    && awk ' \
        $1 == "=>" && $2 == "golang.org/x/net" && $3 == "v0.62.0" {net = 1} \
        $1 == "=>" && $2 == "github.com/klauspost/compress" && $3 == "v1.20.3" {compress = 1} \
        END {exit !(net && compress)}' /out/caddy.buildinfo

FROM ${EDGE_BASE} AS edge
# Alpine's package log contains wall-clock timestamps.
RUN apk add --no-cache --upgrade 'libcrypto3=3.5.10-r0' 'libssl3=3.5.10-r0' 'zlib=1.4-r0' \
    && rm -f /var/log/apk.log
COPY --from=caddy-build /out/caddy /usr/bin/caddy
COPY --from=caddy-build /out/caddy.buildinfo /usr/share/licenses/braidplane/caddy.buildinfo
COPY --from=caddy-build /go/pkg/mod/github.com/caddyserver/caddy/v2@v2.11.9/LICENSE /usr/share/licenses/braidplane/caddy.LICENSE
COPY --from=caddy-build /go/pkg/mod/github.com/klauspost/compress@v1.20.3/LICENSE /usr/share/licenses/braidplane/klauspost-compress.LICENSE
COPY --from=caddy-build /go/pkg/mod/golang.org/x/net@v0.62.0/LICENSE /usr/share/licenses/braidplane/golang-x-net.LICENSE

FROM ${POSTGRES_BASE} AS postgres
RUN apk add --no-cache --upgrade 'libcrypto3=3.5.10-r0' 'libssl3=3.5.10-r0' 'libxml2=2.13.9-r5' \
    && rm -f /var/log/apk.log
