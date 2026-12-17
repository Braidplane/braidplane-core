# syntax=docker/dockerfile:1

FROM golang:1.26.12-bookworm@sha256:3b99e9aac875be108f84977411858dff8155b1ee26f154a4c025139f7b3353ff AS go-builder
WORKDIR /src
ENV GOWORK=off
COPY go.mod go.sum ./
RUN --mount=type=cache,id=braidplane-core-go-mod,target=/go/pkg/mod go mod download
COPY . ./
# Imported layers do not guarantee that the module cache mount is populated.
RUN --mount=type=cache,id=braidplane-core-go-mod,target=/go/pkg/mod \
    go mod download \
    && go mod verify \
    && cd "$(go env GOMODCACHE)/cache/download" \
    && sha256sum --check /src/MPL_SOURCES.sha256 \
    && while read -r checksum archive; do \
        mkdir -p "/out/mpl-sources/$(dirname "$archive")"; \
        cp "$archive" "/out/mpl-sources/$archive" || exit 1; \
    done < /src/MPL_SOURCES.sha256
RUN mkdir -m 1777 /runtime-tmp
RUN --mount=type=cache,id=braidplane-core-go-mod,target=/go/pkg/mod \
    --mount=type=cache,id=braidplane-core-go-build,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /out/braidplane-healthcheck ./cmd/healthcheck \
    && CGO_ENABLED=0 go build -trimpath -o /out/braidplane-server . \
    && CGO_ENABLED=0 go build -trimpath -o /out/braidplane-admin ./cmd/admin \
    && CGO_ENABLED=0 go build -trimpath -o /out/braidplane-frontend ./cmd/frontend \
    && CGO_ENABLED=0 go build -trimpath -o /out/braidplane-migrate ./cmd/migrate \
    && CGO_ENABLED=0 go build -trimpath -o /out/braidplane ./cli/cmd/braidplane
RUN test "$(dpkg-query -W -f='${Version}' ca-certificates)" = '20250419~deb12u2'
ADD --checksum=sha256:a041820e6feb1effe0598f80e02fb62a40ef312678b85cfbb57d2864d0b5c0b7 \
    https://snapshot.debian.org/file/197e29fabc23db787ce0b5790c82e47db11df66a \
    /out/runtime-sources/ca-certificates_20250419~deb12u2.dsc
ADD --checksum=sha256:934942a985b2efd7a8c122cb1d42cd87911cf6ac365c545938619fcf268ea8f4 \
    https://snapshot.debian.org/file/fde2c52fcb2eca9b91939d726dcce3cc6b6def90 \
    /out/runtime-sources/ca-certificates_20250419~deb12u2.tar.xz

FROM node:24.19.0-bookworm-slim@sha256:a9f5f7c91a432850b2a8a7797adf5eadb6c733ceed61167806cee7ea7fbc29df AS styles
WORKDIR /src/frontend
COPY frontend/package.json frontend/package-lock.json ./
# Match ci/toolchain/versions.env instead of relying on the image's npm version.
RUN npm install --global npm@11.17.0
RUN --mount=type=cache,id=braidplane-core-npm,target=/root/.npm npm ci
COPY frontend ./
RUN npm run build:css

FROM scratch AS release-evidence
COPY --from=go-builder /out/ /out/
COPY --from=styles /src/frontend/assets/ /frontend-assets/

FROM debian:bookworm-20261104-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc AS debian-runtime-build
WORKDIR /build
COPY docker/openssh-client-rekey.patch /build/
RUN sed -i 's/^Types: deb$/Types: deb deb-src/' /etc/apt/sources.list.d/debian.sources \
    && apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get build-dep -y --no-install-recommends openssh=1:9.2p1-2+deb12u10 \
    && apt-get source openssh=1:9.2p1-2+deb12u10 \
    && cd openssh-9.2p1 \
    && patch --fuzz=0 -p1 < ../openssh-client-rekey.patch \
    && sed -i '1s/deb12u10)/deb12u10+braidplane1)/' debian/changelog \
    && DEB_BUILD_OPTIONS=nocheck dpkg-buildpackage -B -us -uc \
    && mv ../openssh-client_*.deb /build/openssh-client.deb

RUN dpkg-source -x /build/openssh_9.2p1-2+deb12u10.dsc /tmp/openssh-source \
    && cp /build/openssh_9.2p1.orig.tar.* /tmp/ \
    && cd /tmp/openssh-source \
    && cp /build/openssh-client-rekey.patch debian/patches/ \
    && printf '\nopenssh-client-rekey.patch\n' >> debian/patches/series \
    && sed -i '1s/deb12u10)/deb12u10+braidplane1)/' debian/changelog \
    && dpkg-source -b . \
    && mkdir /build/openssh-sources \
    && cp ../openssh_*.orig.tar.* ../openssh_*+braidplane1.dsc ../openssh_*+braidplane1.debian.tar.* /build/openssh-sources/

WORKDIR /libtasn1-build
COPY docker/libtasn1-cve-2025-13151.patch /libtasn1-build/
RUN DEBIAN_FRONTEND=noninteractive apt-get build-dep -y --no-install-recommends libtasn1-6=4.19.0-2+deb12u1 \
    && apt-get source libtasn1-6=4.19.0-2+deb12u1 \
    && cd libtasn1-6-4.19.0 \
    && cp ../libtasn1-cve-2025-13151.patch debian/patches/ \
    && printf '\nlibtasn1-cve-2025-13151.patch\n' >> debian/patches/series \
    && sed -i '1s/deb12u1)/deb12u1+braidplane1)/' debian/changelog \
    && dpkg-source -b . \
    && dpkg-buildpackage -B -us -uc \
    && mv ../libtasn1-6_*_*.deb /build/libtasn1-6.deb \
    && mkdir /build/libtasn1-sources \
    && cp ../*.orig.tar.* ../*+braidplane1.dsc ../*+braidplane1.debian.tar.* /build/libtasn1-sources/

WORKDIR /expat-build
# Rebuild Debian's fixed source against Bookworm without adding a binary repository.
RUN printf '%s\n' 'deb-src http://deb.debian.org/debian-security trixie-security main' > /etc/apt/sources.list.d/expat-source.list \
    && apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get build-dep -y --no-install-recommends expat=2.9.0-1~deb13u1 \
    && apt-get source expat=2.9.0-1~deb13u1 \
    && cd expat-2.9.0 \
    && sed -i '1s/~deb13u1)/~deb13u1+braidplane1)/' debian/changelog \
    && dpkg-source -b . \
    && dpkg-buildpackage -B -us -uc \
    && make -C build check \
    && mv ../libexpat1_*_*.deb /build/libexpat1.deb \
    && mkdir /build/expat-sources \
    && cp ../*.orig.tar.* ../*+braidplane1.dsc ../*+braidplane1.debian.tar.* /build/expat-sources/

FROM debian:bookworm-20261104-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc AS backend
RUN --mount=type=bind,from=debian-runtime-build,source=/build/openssh-client.deb,target=/tmp/openssh-client.deb \
    --mount=type=bind,from=debian-runtime-build,source=/build/libtasn1-6.deb,target=/tmp/libtasn1-6.deb \
    --mount=type=bind,from=debian-runtime-build,source=/build/libexpat1.deb,target=/tmp/libexpat1.deb \
    apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        ca-certificates git /tmp/openssh-client.deb /tmp/libtasn1-6.deb /tmp/libexpat1.deb tzdata \
        libpam0g libpam-modules libpam-modules-bin libpam-runtime zlib1g \
        bsdutils=1:2.38.1-5+deb12u4 libblkid1=2.38.1-5+deb12u4 libmount1=2.38.1-5+deb12u4 \
        libsmartcols1=2.38.1-5+deb12u4 libuuid1=2.38.1-5+deb12u4 mount=2.38.1-5+deb12u4 \
        util-linux=2.38.1-5+deb12u4 util-linux-extra=2.38.1-5+deb12u4 \
        libc-bin=2.36-9+deb12u15 libc6=2.36-9+deb12u15 libzstd1=1.5.4+dfsg2-5+deb12u1 \
        login=1:4.13.1+dfsg1-0+deb12u1 passwd=1:4.13.1+dfsg1-0+deb12u1 \
    && for package in libpam0g libpam-modules libpam-modules-bin libpam-runtime; do \
        dpkg --compare-versions "$(dpkg-query -W -f='${Version}' "$package")" ge '1.5.2-6+deb12u3' || exit 1; \
    done \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' zlib1g)" ge '1:1.2.13.dfsg-1+deb12u1' \
    && test "$(dpkg-query -W -f='${Version}' openssh-client)" = '1:9.2p1-2+deb12u10+braidplane1' \
    && test "$(dpkg-query -W -f='${Version}' libtasn1-6)" = '4.19.0-2+deb12u1+braidplane1' \
    && test "$(dpkg-query -W -f='${Version}' libexpat1)" = '2.9.0-1~deb13u1+braidplane1' \
    && test "$(dpkg-query -W -f='${Version}' ca-certificates)" = '20250419~deb12u2' \
    && rm -rf /var/lib/apt/lists/* \
    && echo 'braidplane:x:65532:65532:Braidplane runtime:/tmp:/usr/sbin/nologin' >> /etc/passwd \
    && echo 'braidplane:x:65532:' >> /etc/group
WORKDIR /app
COPY LICENSE NOTICE THIRD_PARTY_NOTICES.txt MPL_SOURCES.sha256 SOURCE_AVAILABILITY.txt /usr/share/licenses/braidplane/
COPY --from=go-builder /out/mpl-sources /usr/share/licenses/braidplane/sources
COPY --from=go-builder /out/runtime-sources /usr/share/licenses/braidplane/sources/runtime
COPY --from=debian-runtime-build /build/libtasn1-sources /usr/share/licenses/braidplane/sources/runtime/libtasn1-6
COPY --from=debian-runtime-build /build/openssh-sources /usr/share/licenses/braidplane/sources/runtime/openssh
COPY --from=debian-runtime-build /build/expat-sources /usr/share/licenses/braidplane/sources/runtime/expat
COPY --from=go-builder /out/braidplane-healthcheck /braidplane-healthcheck
COPY --from=go-builder /out/braidplane-server /braidplane-server
COPY --from=go-builder /out/braidplane-admin /braidplane-admin
COPY --chmod=0555 connector/git/ssh-askpass.sh /usr/local/libexec/braidplane/git-ssh-askpass
COPY config.toml /etc/braidplane/config.toml
ENV CONFIG_PATH=/etc/braidplane/config.toml HOME=/tmp
USER 65532:65532
EXPOSE 3001
ENTRYPOINT ["/braidplane-server"]
CMD ["api"]

FROM scratch AS frontend
COPY LICENSE NOTICE THIRD_PARTY_NOTICES.txt MPL_SOURCES.sha256 SOURCE_AVAILABILITY.txt /usr/share/licenses/braidplane/
COPY --from=go-builder /out/mpl-sources /usr/share/licenses/braidplane/sources
COPY --from=go-builder /out/runtime-sources /usr/share/licenses/braidplane/sources/runtime
COPY --from=go-builder /usr/share/doc/ca-certificates/copyright /usr/share/licenses/braidplane/runtime/ca-certificates.copyright
COPY --from=go-builder /usr/share/doc/tzdata/copyright /usr/share/licenses/braidplane/runtime/tzdata.copyright
COPY --from=go-builder /usr/share/common-licenses/GPL-2 /usr/share/licenses/braidplane/runtime/GPL-2
COPY --from=go-builder --chmod=1777 /runtime-tmp /tmp
WORKDIR /app
COPY --from=go-builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=go-builder /usr/share/zoneinfo /usr/share/zoneinfo
COPY --from=go-builder /out/braidplane-healthcheck /braidplane-healthcheck
COPY --from=go-builder /out/braidplane-frontend /braidplane-frontend
COPY --from=styles /src/frontend/assets ./frontend/assets
COPY brand/icons ./brand/icons
COPY config.toml /etc/braidplane/config.toml
ENV CONFIG_PATH=/etc/braidplane/config.toml
USER 65532:65532
EXPOSE 3002
ENTRYPOINT ["/braidplane-frontend"]

FROM scratch AS migrate
COPY LICENSE NOTICE THIRD_PARTY_NOTICES.txt MPL_SOURCES.sha256 SOURCE_AVAILABILITY.txt /usr/share/licenses/braidplane/
COPY --from=go-builder /out/mpl-sources /usr/share/licenses/braidplane/sources
COPY --from=go-builder /out/runtime-sources /usr/share/licenses/braidplane/sources/runtime
COPY --from=go-builder /usr/share/doc/ca-certificates/copyright /usr/share/licenses/braidplane/runtime/ca-certificates.copyright
COPY --from=go-builder /usr/share/doc/tzdata/copyright /usr/share/licenses/braidplane/runtime/tzdata.copyright
COPY --from=go-builder /usr/share/common-licenses/GPL-2 /usr/share/licenses/braidplane/runtime/GPL-2
COPY --from=go-builder --chmod=1777 /runtime-tmp /tmp
COPY --from=go-builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=go-builder /usr/share/zoneinfo /usr/share/zoneinfo
COPY --from=go-builder /out/braidplane-migrate /braidplane-migrate
COPY postgres/migrations /postgres/migrations
USER 65532:65532
ENTRYPOINT ["/braidplane-migrate"]
CMD ["up"]

FROM scratch AS cli
COPY LICENSE NOTICE THIRD_PARTY_NOTICES.txt MPL_SOURCES.sha256 SOURCE_AVAILABILITY.txt /usr/share/licenses/braidplane/
COPY --from=go-builder /out/mpl-sources /usr/share/licenses/braidplane/sources
COPY --from=go-builder /out/runtime-sources /usr/share/licenses/braidplane/sources/runtime
COPY --from=go-builder /usr/share/doc/ca-certificates/copyright /usr/share/licenses/braidplane/runtime/ca-certificates.copyright
COPY --from=go-builder /usr/share/doc/tzdata/copyright /usr/share/licenses/braidplane/runtime/tzdata.copyright
COPY --from=go-builder /usr/share/common-licenses/GPL-2 /usr/share/licenses/braidplane/runtime/GPL-2
COPY --from=go-builder --chmod=1777 /runtime-tmp /tmp
COPY --from=go-builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=go-builder /usr/share/zoneinfo /usr/share/zoneinfo
COPY --from=go-builder /out/braidplane /braidplane
ENV HOME=/tmp
USER 65532:65532
ENTRYPOINT ["/braidplane"]
