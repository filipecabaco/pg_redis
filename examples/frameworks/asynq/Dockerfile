# asynq, pinned in go.mod and go.sum, built into one binary that is both the
# scenario and, run as `app worker <role>`, the asynq worker it starts.
FROM golang:1.27.4-trixie AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -o /app .

FROM debian:trixie-20261123-slim
COPY --from=build /app /app
ENTRYPOINT ["/app"]
