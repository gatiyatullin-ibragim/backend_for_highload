# SIS 4: один образ, два бинарника — сервис (MODE=api|worker) и нагрузочный генератор.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/notification ./server \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/loadgen ./cmd/loadgen

FROM scratch
COPY --from=build /out/ /
USER 65534:65534
EXPOSE 50051 8080
ENTRYPOINT ["/notification"]
