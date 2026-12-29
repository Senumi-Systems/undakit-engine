FROM golang:1.25-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/undakit-email-sidecar ./cmd/undakit-email-sidecar
COPY contract/sidecar/email ./contract/sidecar/email
COPY internal/email ./internal/email
COPY sidecars/email ./sidecars/email
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/undakit-email-sidecar ./cmd/undakit-email-sidecar

FROM alpine:3.21
RUN apk add --no-cache ca-certificates curl
COPY --from=build /out/undakit-email-sidecar /usr/local/bin/undakit-email-sidecar
USER 65532:65532
ENTRYPOINT ["undakit-email-sidecar"]
