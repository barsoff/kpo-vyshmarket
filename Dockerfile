FROM golang:1.25.5-alpine AS source
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal

FROM source AS build
ARG SERVICE
RUN CGO_ENABLED=0 go build -trimpath -o /app ./cmd/${SERVICE}

FROM scratch
COPY --from=build /app /app
USER 65532:65532
ENTRYPOINT ["/app"]
