FROM golang:1.27-alpine AS builder
# Let go.mod's go line pull a newer patch toolchain if this image is older.
ENV GOTOOLCHAIN=auto

RUN apk update && apk add --no-cache git

WORKDIR /go/src/app
COPY . .

RUN apk add git
# Static build required so that we can safely copy the binary over.
# `-tags timetzdata` embeds zone info from the "time/tzdata" package.
RUN CGO_ENABLED=0 go install -ldflags '-extldflags "-static"' -tags timetzdata

FROM scratch
# the test program:
COPY --from=builder /go/bin/indexstar /indexstar
# the tls certificates:
# NB: this pulls directly from the upstream image, which already has ca-certificates:
COPY --from=alpine:latest /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
ENTRYPOINT ["/indexstar"]