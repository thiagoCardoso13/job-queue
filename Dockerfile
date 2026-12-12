FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /jobq ./cmd/jobq

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /jobq /jobq
ENTRYPOINT ["/jobq"]
