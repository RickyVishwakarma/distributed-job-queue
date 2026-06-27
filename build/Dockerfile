# Multi-stage build shared by both binaries. Select the target with
#   --build-arg SERVICE=api   (or worker)
#
# Stage 1 compiles a fully static binary; stage 2 is a distroless, non-root
# runtime image containing only the binary — small attack surface, no shell.

FROM golang:1.25-alpine AS build
WORKDIR /src

# Resolve dependencies first so this layer is cached across source-only changes.
COPY go.mod ./
COPY go.sum* ./
RUN go mod download || true

COPY . .
# Ensure go.sum is complete even on a first build, then compile statically.
RUN go mod tidy
ARG SERVICE=api
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/${SERVICE}

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
USER nonroot:nonroot
ENTRYPOINT ["/app"]
