# Builds every service binary into one image, so dependencies compile once and
# a single image is exported; each compose service picks its binary with
# entrypoint /app/<service>.
FROM golang:1.27-alpine AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /out/ \
      ./avg_joiner ./chaos_monkey ./client ./count_words ./filter_q5 ./gateway ./images_downloader \
      ./parser ./results_q1 ./results_q2 ./results_q5 ./router ./split_words \
      ./sum_q4 ./sum_q5 ./tokenizer ./top20_joiner ./top20_reducer ./watchdog ./words_shared

FROM alpine:3.20
RUN apk --no-cache add ca-certificates tzdata
WORKDIR /app
COPY --from=builder /out/ /app/
