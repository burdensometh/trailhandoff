ARG GO_IMAGE=golang:1.24.2-bookworm
FROM ${GO_IMAGE} AS source
USER root
ARG GOPROXY=https://proxy.golang.org,direct
ENV PATH=/opt/forgecache-go-1.24.2/bin:$PATH GOTOOLCHAIN=local CGO_ENABLED=0 GOPROXY=${GOPROXY}
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal

FROM source AS check
RUN go test -mod=readonly -count=1 ./...

FROM source AS compile
ARG WORKER_CONTRACT=portable
RUN go build -mod=readonly -trimpath -ldflags "-X trailhandoff/internal/ops.workerContract=${WORKER_CONTRACT}" -o /out/trailhandoff ./cmd/trailhandoff

FROM scratch
COPY --from=compile /out/trailhandoff /trailhandoff
USER 65532:65532
ENTRYPOINT ["/trailhandoff"]
