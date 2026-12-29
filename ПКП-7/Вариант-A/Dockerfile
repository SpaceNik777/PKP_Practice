FROM golang:1.26.3-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG SERVICE
RUN CGO_ENABLED=0 go build -trimpath -o /server ./cmd/${SERVICE}
FROM build AS checks
ENV CGO_ENABLED=0
ENTRYPOINT ["go", "test", "-v", "-tags=integration", "-count=1", "./tests"]
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /server /server
ENTRYPOINT ["/server"]
