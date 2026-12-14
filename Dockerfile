FROM golang:1.19-alpine as development

ENV CGO_ENABLED=1

WORKDIR /go/src/app

RUN apk update && apk add git
COPY . .
# Pinned: reflex >= v0.3.2 requires Go >= 1.24, and this image is Go 1.19.
# `go install` (instead of `go get`) is what actually installs the binary used by the CMD below.
RUN go install github.com/cespare/reflex@v0.3.1
RUN go mod tidy
RUN go build -o gfw-tool main.go

CMD ["reflex", "-c", "./reflex.conf"]

FROM alpine AS build
WORKDIR /opt/
COPY --from=development /go/src/app/gfw-tool gfw-tool
ENTRYPOINT ["/opt/gfw-tool"]