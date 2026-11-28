# Build: docker build -f deploy/Dockerfile -t gfs .   (from the repository root)
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/gfs ./cmd/gfs

FROM alpine:3.20
COPY --from=build /out/gfs /usr/local/bin/gfs
ENTRYPOINT ["gfs"]
