# Booking service image. ./setup.sh deploy builds it from the repo root for linux/amd64
# and runs it on ECS Fargate (infra/deploy-contract.md).
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY src ./src
# STORE_BACKEND=raft uses the Raft client in raft/ (raft/client and what it imports)
COPY raft ./raft
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /booking ./src/api

# alpine, not distroless: the E5 freeze fault needs a shell and pkill inside the task,
# and finds the server by its process name, "booking"
FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=build /booking /booking
EXPOSE 8080
ENTRYPOINT ["/booking"]
