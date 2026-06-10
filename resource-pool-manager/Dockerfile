# Build the manager binary
FROM docker.io/golang:1.26.2 AS builder
ARG TARGETOS
ARG TARGETARCH

WORKDIR /workspace

COPY cluster-api-provider-dci/go.mod /cluster-api-provider-dci/go.mod
COPY cluster-api-provider-dci/go.sum /cluster-api-provider-dci/go.sum
COPY cluster-api-provider-dci/api/v1beta2 /cluster-api-provider-dci/api/v1beta2

# Copy the Go Modules manifests
COPY resource-pool-manager/go.mod go.mod
COPY resource-pool-manager/go.sum go.sum

# cache deps before building and copying source so that we don't need to re-download as much
# and so that source changes don't invalidate our downloaded layer
RUN go mod download

# Copy the go source
COPY resource-pool-manager/cmd/controller/main.go cmd/controller/main.go
COPY resource-pool-manager/api/ api/
COPY resource-pool-manager/pkg/ pkg/
COPY resource-pool-manager/internal/ internal/

# Build
# the GOARCH has not a default value to allow the binary be built according to the host where the command
# was called. For example, if we call make docker-build in a local env which has the Apple Silicon M1 SO
# the docker BUILDPLATFORM arg will be linux/arm64 when for Apple x86 it will be linux/amd64. Therefore,
# by leaving it empty we can ensure that the container and binary shipped on it will have the same platform.
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} go build -a -o manager cmd/controller/main.go

# Use distroless as minimal base image to package the manager binary
# Refer to https://github.com/GoogleContainerTools/distroless for more details
FROM gcr.io/distroless/static:nonroot
WORKDIR /
COPY --from=builder /workspace/manager .
USER 65532:65532

ENTRYPOINT ["/manager"]
