# syntax=docker/dockerfile:1

FROM golang:1.22-alpine AS build

ARG CMD_PATH=./cmd/api
ARG BIN_NAME=atlasflow

WORKDIR /src

COPY go.mod ./
COPY . .

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/${BIN_NAME} ${CMD_PATH}

FROM gcr.io/distroless/static:nonroot

ARG BIN_NAME=atlasflow

COPY --from=build /out/${BIN_NAME} /bin/${BIN_NAME}

USER nonroot:nonroot
ENTRYPOINT ["/bin/atlasflow"]

