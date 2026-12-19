FROM golang:1.26.12-alpine3.24@sha256:331a6c8bb44067c328e5bf9b1dece056b1583432ece8f14fd160166c12fc98ef AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/scheduler ./cmd/scheduler
COPY cmd/worker ./cmd/worker
COPY cmd/schedctl ./cmd/schedctl
COPY internal ./internal
COPY pkg ./pkg
COPY examples ./examples
RUN CGO_ENABLED=0 go build -mod=readonly -trimpath -o /bin/scheduler ./cmd/scheduler && \
    CGO_ENABLED=0 go build -mod=readonly -trimpath -o /bin/worker ./cmd/worker && \
    CGO_ENABLED=0 go build -mod=readonly -trimpath -o /bin/schedctl ./cmd/schedctl

FROM alpine:3.23.8@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2
RUN apk add --no-cache ca-certificates
COPY --from=build /bin/scheduler /bin/scheduler
COPY --from=build /bin/worker /bin/worker
COPY --from=build /bin/schedctl /bin/schedctl
USER 65532:65532
EXPOSE 50051 50052
