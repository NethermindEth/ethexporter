FROM golang:1.26.10 AS builder
WORKDIR /src
COPY ../ .
RUN go mod tidy
ENV CGO_ENABLED=0 GOOS=linux GOARCH=amd64
RUN go build -ldflags "-s -w" -o /out/ethexporter .

FROM gcr.io/distroless/static:nonroot
WORKDIR /
COPY --from=builder /out/ethexporter /ethexporter
USER 65532:65532

EXPOSE 9100
ENTRYPOINT ["/ethexporter"]
