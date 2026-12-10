# Discovery sidecar: writes Prometheus file_sd target lists from the ECS API (see main.go)
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /discovery .

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=build /discovery /discovery
ENTRYPOINT ["/discovery"]
