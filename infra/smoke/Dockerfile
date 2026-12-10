# Smoke-test stand-in for the booking service (see main.go). Built by ./setup.sh deploy
# until the booking service's Dockerfile is at the repo root.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /smoke .

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=build /smoke /smoke
EXPOSE 8080
ENTRYPOINT ["/smoke"]
