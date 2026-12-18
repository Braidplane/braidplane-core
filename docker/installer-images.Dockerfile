# syntax=docker/dockerfile:1
ARG EDGE_BASE
ARG POSTGRES_BASE
ARG TARGETARCH

FROM golang:1.26.12-bookworm@sha256:3b99e9aac875be108f84977411858dff8155b1ee26f154a4c025139f7b3353ff AS caddy-build
ENV CGO_ENABLED=0 GOWORK=off GOTOOLCHAIN=local
# Keep the released Caddy code and override dependencies with reviewed security fixes.
RUN go run github.com/caddyserver/xcaddy/cmd/xcaddy@v0.4.7 \
        build v2.11.9 --output /out/caddy \
        --replace golang.org/x/net=golang.org/x/net@v0.64.0 \
        --replace github.com/klauspost/compress=github.com/klauspost/compress@v1.20.3 \
    && go version -m /out/caddy > /out/caddy.buildinfo \
    && awk ' \
        $1 == "=>" && $2 == "golang.org/x/net" && $3 == "v0.64.0" {net = 1} \
        $1 == "=>" && $2 == "github.com/klauspost/compress" && $3 == "v1.20.3" {compress = 1} \
        END {exit !(net && compress)}' /out/caddy.buildinfo

FROM ${EDGE_BASE} AS busybox-amd64
RUN mkdir -p /out/keys /out/sources \
    && cp -R /etc/apk/keys/. /out/keys/
ADD --checksum=sha256:2e1cdc1b658f482e97ce8d58edea938e3673f6a2bea9055d12db7166948181ef \
    https://dl-cdn.alpinelinux.org/alpine/v3.24/main/x86_64/busybox-1.37.0-r34.apk \
    /out/apks/busybox-1.37.0-r34.apk
ADD --checksum=sha256:75f91880569d1342c8a88fb053892e9b549eca0343dd87b9f121a40e7d8c0a88 \
    https://dl-cdn.alpinelinux.org/alpine/v3.24/main/x86_64/busybox-binsh-1.37.0-r34.apk \
    /out/apks/busybox-binsh-1.37.0-r34.apk
ADD --checksum=sha256:c597b511431c129f2e3b942560e345da52a7bfcb800dd89082b6a9b75224e66e \
    https://dl-cdn.alpinelinux.org/alpine/v3.24/main/x86_64/ssl_client-1.37.0-r34.apk \
    /out/apks/ssl_client-1.37.0-r34.apk

# Alpine 3.24's fixed ARM64 APKs are not yet published.
# Build the vendor recipe and distribute its corresponding source.
FROM ${EDGE_BASE} AS busybox-arm64
WORKDIR /aports
ADD --checksum=sha256:73045a1d91f86d40074964319e424beceb306103f4f6dba7645bb42d3c1e9bcc \
    https://codeload.github.com/alpinelinux/aports/tar.gz/6422f83c4def36e87e1f3dab6033284a72f85dae \
    /tmp/aports.tar.gz
RUN apk add --no-cache alpine-sdk zip perl linux-headers 'openssl-dev>3' utmps-dev utmps-static tzdata \
    && mkdir -p main /out/apks /out/keys /out/sources \
    && cp -R /etc/apk/keys/. /out/keys/ \
    && tar -xzf /tmp/aports.tar.gz --strip-components=1 -C /aports \
        aports-6422f83c4def36e87e1f3dab6033284a72f85dae/main/busybox \
    && cp -R main/busybox /out/sources/aports-busybox \
    && git init -q \
    && git add main/busybox \
    && GIT_AUTHOR_DATE=2026-12-16T13:21:33Z GIT_COMMITTER_DATE=2026-12-16T13:21:33Z \
        git -c user.name=Braidplane -c user.email=releases@braidplane.com commit -qm 'Pin Alpine packaging' \
    && abuild-keygen -an \
    && cp /root/.abuild/*.rsa.pub /etc/apk/keys/ \
    && cp /root/.abuild/*.rsa.pub /out/keys/ \
    && cd main/busybox \
    && SUDO_APK='apk --no-cache' abuild -Fr -P /packages \
    && cp /packages/main/*/busybox-1.37.0-r34.apk \
        /packages/main/*/busybox-binsh-1.37.0-r34.apk /packages/main/*/ssl_client-1.37.0-r34.apk /out/apks/ \
    && cp /var/cache/distfiles/busybox-1.37.0.tar.bz2 /out/sources/ \
    && rm /root/.abuild/*.rsa

FROM busybox-${TARGETARCH} AS busybox-packages

FROM ${EDGE_BASE} AS edge
# Alpine's package log contains wall-clock timestamps.
RUN --mount=type=bind,from=busybox-packages,source=/out,target=/tmp/patches \
    apk add --no-cache --upgrade --keys-dir /tmp/patches/keys /tmp/patches/apks/*.apk \
        'libcrypto3=3.5.10-r0' 'libssl3=3.5.10-r0' 'zlib=1.4-r0' \
    && rm -f /var/log/apk.log
COPY --from=busybox-packages /out/sources/ /usr/share/licenses/braidplane/sources/runtime/busybox/
COPY --from=caddy-build /out/caddy /usr/bin/caddy
COPY --from=caddy-build /out/caddy.buildinfo /usr/share/licenses/braidplane/caddy.buildinfo
COPY --from=caddy-build /go/pkg/mod/github.com/caddyserver/caddy/v2@v2.11.9/LICENSE /usr/share/licenses/braidplane/caddy.LICENSE
COPY --from=caddy-build /go/pkg/mod/github.com/klauspost/compress@v1.20.3/LICENSE /usr/share/licenses/braidplane/klauspost-compress.LICENSE
COPY --from=caddy-build /go/pkg/mod/golang.org/x/net@v0.64.0/LICENSE /usr/share/licenses/braidplane/golang-x-net.LICENSE

FROM ${POSTGRES_BASE} AS postgres
RUN --mount=type=bind,from=busybox-packages,source=/out,target=/tmp/patches \
    apk add --no-cache --upgrade --keys-dir /tmp/patches/keys /tmp/patches/apks/*.apk \
        'libcrypto3=3.5.10-r0' 'libssl3=3.5.10-r0' 'libxml2=2.13.9-r5' 'krb5-libs=1.22.4-r0' \
    && rm -f /var/log/apk.log
COPY --from=busybox-packages /out/sources/ /usr/share/licenses/braidplane/sources/runtime/busybox/
COPY scripts/installation/postgresql.COPYRIGHT /usr/share/licenses/braidplane/postgresql.COPYRIGHT
RUN test "$(postgres --version)" = "postgres (PostgreSQL) 18.7" \
    && echo '3d6af92ff8a4c2cdf69afb1cf44edea727922f5cd0cf8b5f72b11cdecac8fdfd  /usr/share/licenses/braidplane/postgresql.COPYRIGHT' | sha256sum -c -
