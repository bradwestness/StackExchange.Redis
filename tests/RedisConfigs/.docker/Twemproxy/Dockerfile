# twemproxy (nutcracker), built from the upstream release tarball: there is no maintained official image
FROM alpine:3.20 AS build
ARG TWEMPROXY_VERSION=0.5.0
RUN apk add --no-cache build-base curl
RUN curl -fsSL "https://github.com/twitter/twemproxy/releases/download/${TWEMPROXY_VERSION}/twemproxy-${TWEMPROXY_VERSION}.tar.gz" | tar xz \
 && cd "twemproxy-${TWEMPROXY_VERSION}" \
 && ./configure --prefix=/usr/local \
 && make -j"$(nproc)" \
 && make install

FROM alpine:3.20
COPY --from=build /usr/local/sbin/nutcracker /usr/local/sbin/nutcracker
COPY nutcracker.yml /etc/nutcracker.yml
EXPOSE 7016
CMD ["nutcracker", "-c", "/etc/nutcracker.yml", "-v", "6"]
