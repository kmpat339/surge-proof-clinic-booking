# Admission worker image (E4, Milena's src/admitter): built from the repo root so it gets
# go.mod, go.sum and src/, like the booking service.
#   docker build -f infra/admitter/Dockerfile .
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY src ./src
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /admitter ./src/admitter

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=build /admitter /admitter
EXPOSE 8080
ENTRYPOINT ["/admitter"]
