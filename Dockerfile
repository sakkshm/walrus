FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /walrus ./cmd/walrus

FROM alpine:3.21
COPY --from=build /walrus /walrus
EXPOSE 8080
ENTRYPOINT ["/walrus"]
