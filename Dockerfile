# syntax=docker/dockerfile:1
FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/telesqs ./cmd/telesqs

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/telesqs /telesqs
ENTRYPOINT ["/telesqs"]
