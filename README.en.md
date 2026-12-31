<p align="center"><img alt="Gatuno Scraper logo" src=".github/assets/logo.svg" width="96" /></p>

<h1 align="center">Gatuno Scraper</h1>

<p align="center">Manga scraping in Go with Playwright, Kafka and S3</p>

<p align="center"><b>English</b> · <a href="README.md">Português (BR)</a></p>

<p align="center">
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/github/stars/gatuno-manga/scrapper.svg?variant=secondary&size=sm&mode=dark" /><img alt="GitHub Stars" src="https://shieldcn.dev/github/stars/gatuno-manga/scrapper.svg?variant=secondary&size=sm&mode=light" /></picture>
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/github/forks/gatuno-manga/scrapper.svg?variant=secondary&size=sm&mode=dark" /><img alt="GitHub Forks" src="https://shieldcn.dev/github/forks/gatuno-manga/scrapper.svg?variant=secondary&size=sm&mode=light" /></picture>
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/github/watchers/gatuno-manga/scrapper.svg?variant=secondary&size=sm&mode=dark" /><img alt="Watchers" src="https://shieldcn.dev/github/watchers/gatuno-manga/scrapper.svg?variant=secondary&size=sm&mode=light" /></picture>
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/github/contributors/gatuno-manga/scrapper.svg?theme=emerald&size=sm&mode=dark" /><img alt="Contributors" src="https://shieldcn.dev/github/contributors/gatuno-manga/scrapper.svg?theme=emerald&size=sm&mode=light" /></picture>
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/github/license/gatuno-manga/scrapper.svg?variant=ghost&size=sm&mode=dark" /><img alt="License" src="https://shieldcn.dev/github/license/gatuno-manga/scrapper.svg?variant=ghost&size=sm&mode=light" /></picture>
</p>

<p align="center">
  <img alt="Go" src="https://shieldcn.dev/badge/Language-Go-00ADD8.svg?logo=go&variant=branded&size=sm" />
  <img alt="Prometheus" src="https://shieldcn.dev/badge/Metrics-Prometheus-E6522C.svg?logo=prometheus&variant=branded&size=sm" />
  <img alt="Apache Kafka" src="https://shieldcn.dev/badge/Messaging-Apache_Kafka-231F20.svg?logo=apachekafka&variant=branded&size=sm" />
  <img alt="Redis" src="https://shieldcn.dev/badge/Cache-Redis-FF4438.svg?logo=redis&variant=branded&size=sm" />
  <img alt="MinIO" src="https://shieldcn.dev/badge/Storage-MinIO-C72E49.svg?logo=minio&variant=branded&size=sm" />
  <img alt="Docker" src="https://shieldcn.dev/badge/Tool-Docker-2496ED.svg?logo=docker&variant=branded&size=sm" />
</p>

# 📖 About

Gatuno Scraper is the Gatuno service that collects titles from their source websites. It consumes requests from Kafka, opens the pages in a Chromium driven by Playwright (local, or a [Browserless](https://github.com/browserless/browserless) instance over CDP), extracts chapters, covers and title information, uploads the raw images to S3-compatible storage and publishes a completion event. The service has no database: each website's configuration is either embedded in the request or read from Redis, under the `website:config:<id>` key.

- **Requests:** chapter, new title, title update, covers, standalone images and test script, each with its own topic and consumer group.
- **Browsing:** scripts before and after page load, injected cookies, `localStorage` and `sessionStorage`, URL filters, and network interception to reuse the images the browser has already downloaded, with a cache bounded by `CACHE_MAX_SIZE_MB`. On websites with `useScreenshotMode`, each element matched by the image selector is captured as a PNG, for pages drawn on `<canvas>`.
- **Concurrency:** up to `CHAPTER_WORKERS` chapters at once, and a website with up to 2000 chapters queued does not delay the others. Rate limiting and a semaphore distributed over Redis, with at most `concurrencyLimit` browsers per domain (two, if the website does not set it), and a browser context pool bounded by `BROWSER_POOL_SIZE`.
- **Images:** each image goes to the bucket named in the request, with a UUIDv7 ID, and triggers a request on `image.processing.requested` for [Gatuno File Processor](https://github.com/gatuno-manga/file-processor) to write the processed version to the `PROCESSED_IMAGES_BUCKET` bucket.
- **Operations:** invalid messages go to the dead-letter queue with a redacted payload, shutdown waits for in-flight jobs, logs are structured, and an ops server exposes health checks, Prometheus metrics and optional pprof.

# 💻 Getting Started

### Requirements

- [Docker](https://docs.docker.com/get-started/get-docker/) with Docker Compose (Docker option)
- [Go](https://go.dev/dl/) 1.26.3 or later (local execution)
- An [Apache Kafka](https://kafka.apache.org/downloads) broker, a [Redis](https://redis.io/downloads/) server and S3-compatible storage, such as [MinIO](https://min.io/download), reachable by the service

### Installation

1. Clone the repository:

   ```sh
   git clone https://github.com/gatuno-manga/scrapper.git
   ```

2. Enter the project directory:

   ```sh
   cd scrapper
   ```

#### Option 1: Docker

3. Create `.env` from the example:

   ```sh
   cp .env.example .env
   ```

   Inside the container, `localhost` is the container itself: replace `KAFKA_BROKERS`, `REDIS_HOST` and `STORAGE_ENDPOINT` with addresses reachable on the `gatuno_gatuno-net` network. Both Compose files already override `BROWSER_URL` and `FLARESOLVERR_URL`.

4. Start the containers. The development Compose file uses the external `gatuno_gatuno-net` network. If it does not exist yet, create it with `docker network create gatuno_gatuno-net`.

   ```sh
   docker compose -f docker-compose.prod.yml up -d --build   # production image
   docker compose -f docker-compose.dev.yml up --build --watch   # development with hot reload (Air)
   ```

   The ops server listens on `localhost:6060`. In production, the port is only published on the host's loopback.

#### Option 2: Local execution

3. Create `.env` from the example. The service loads `.env` from the current directory, and missing variables use the defaults in the table below.

   ```sh
   cp .env.example .env
   ```

4. Pick the browser. With `BROWSER_URL` set, the service connects to Browserless; the one in the development Compose file listens on `ws://localhost:3002`:

   ```sh
   docker compose -f docker-compose.dev.yml up -d browserless
   ```

   With `BROWSER_URL` empty, the service launches a local Chromium, which has to be installed first:

   ```sh
   go run github.com/mxschmitt/playwright-go/cmd/playwright install --with-deps
   ```

   For sites with `useFlareSolverr`, also start FlareSolverr, which listens on `http://localhost:8191`:

   ```sh
   docker compose -f docker-compose.dev.yml up -d flaresolverr
   ```

5. Download the dependencies and start the service:

   ```sh
   go mod download
   go run ./cmd/scraper
   ```

# 🧪 Test CLI

The CLI runs the scraper directly, without Kafka, Redis or S3, and prints the result to the terminal. It also reads `.env`, so it uses the Browserless at `BROWSER_URL` or, without it, the local Chromium.

```sh
# Chapter: title and images from CSS selectors
go run ./cmd/cli -mode chapter -url "https://example.com/manga/c1" -title-sel "h1" -images-sel ".content img" -bypass

# Title: runs the extraction script on the title's page
go run ./cmd/cli -mode book -url "https://example.com/manga/m1" -script "(() => ({ title: document.title, chapters: [] }))()"

# Standalone script
go run ./cmd/cli -mode test -url "https://example.com" -script "document.title"
go run ./cmd/cli -mode test -url "https://example.com" -script "document.title" -flaresolverr

# Chapter from a JSON request, in the same format as the chapter topic
go run ./cmd/cli -mode json -file request.json
```

`-bypass` turns on the wait for the Cloudflare challenge; in `json` mode, the options come from the request's `websiteConfig`. `-flaresolverr`, only in `test` mode, solves the challenge with the FlareSolverr at `FLARESOLVERR_URL`.

# 🔌 API-based Chapters

A website with `chapterExtractScript` in its configuration gets its chapter images from its API, without loading or scrolling the page:

```js
async ({ targetUrl }) => {
  const id = new URL(targetUrl).pathname.split('/').pop();
  const response = await fetch('https://api.example.com/chapters/' + id);
  const { pages } = await response.json();
  return pages.map((page) => 'https://cdn.example.com/' + page);
}
```

- **Contract:** the function receives `{ targetUrl }`, the chapter URL, and returns the list of absolute image URLs (`http` or `https`), in reading order. Any other result, an error or more than 60 s fail the chapter with `SCRAPE_FAILED`; an empty list, with `NO_IMAGES`.
- **Environment:** the script runs in the browser, on an empty page at the chapter's address. No request goes to that address, and CORS is off.
- **What applies from the website:** `headers`, `cookies`, `proxyUrl` and `useFlareSolverr` apply to the script's calls and to the image downloads. For `fetch` to send cookies to another origin, use `credentials: 'include'`. The page options (`selector`, `preScript`, `posScript`, `localStorage`, `sessionStorage`, `useScreenshotMode` and `useNetworkInterception`) are ignored, and the chapter title is empty.

To try it without the rest of the system, use the CLI's `json` mode with the script in `websiteConfig.chapterExtractScript`.

# 🖼️ Image Downloads

Each website can tune the download of its images with these optional configuration fields. Without them, or with a value out of range, the default applies:

| Field | Description | Default |
| :--- | :--- | :--- |
| `rateLimitPerSecond` | Images per second on each domain, across all instances. Greater than `0`. | `3` |
| `rateLimitBurst` | Images that can go out at once before that rate applies. Greater than `0`. | `5` |
| `downloadJitterMs` | Longest random delay before each image, in ms; `0` removes the delay. | between 200 and 700 ms |
| `useDirectImageDownload` | Downloads the images straight from Go, with the website's headers, cookies and proxy, without going through Playwright. On the first failure, the rest of the chapter goes back to Playwright. Ignored with `useFlareSolverr` or `cloudflareBypass`. | `false` |

Each chapter downloads up to 5 images at a time. Two websites with different limits on the same domain do not share the limit: their rates add up.

# 🩺 Health, Metrics and Profiling

The service always starts an ops HTTP server next to the Kafka consumers, on `OPS_ADDR` (`:6060` by default):

| Route | Purpose |
| :--- | :--- |
| `GET /healthz` | Liveness: the process is up, with no dependency checks. |
| `GET /readyz` | Readiness: checks Redis, the browser and Kafka, and answers `503` if any of them is unreachable. |
| `GET /metrics` | Prometheus metrics, prefixed with `scraper_`. |
| `/debug/pprof/*` | pprof, only with `PPROF_ENABLED=true`. |

pprof has no authentication: never expose this port publicly.

```sh
PPROF_ENABLED=true go run ./cmd/scraper
go tool pprof -http=:8080 http://localhost:6060/debug/pprof/heap
```

# ⚙️ Environment Variables

| Variable | Description | Default |
| :--- | :--- | :--- |
| `COMPOSE_FILE` | File used by `docker compose` when the command gets no `-f`. `.env.example` points to the development one. | - |
| `KAFKA_BROKERS` | Comma-separated Kafka brokers. | `localhost:9092` |
| `KAFKA_GROUP_ID` | Consumer group prefix. Each input topic uses `<prefix>-chapter`, `<prefix>-newbook` and so on. | `scraper-microservice` |
| `KAFKA_WRITE_TIMEOUT` | Kafka write timeout, in seconds. | `10` |
| `KAFKA_READ_TIMEOUT` | Kafka read timeout, in seconds. | `10` |
| `KAFKA_REQUIRED_ACKS` | Acknowledgements required on publish: `-1` (all replicas), `0` or `1` (leader only). | `1` |
| `KAFKA_ALLOW_AUTO_TOPIC_CREATION` | With `true`, the producer creates missing topics. Use it in development only. | `false` |
| `STORAGE_ENDPOINT` | S3-compatible storage endpoint (RustFS, MinIO, AWS). The `http://` or `https://` prefix is stripped. | `localhost:9000` |
| `STORAGE_ACCESS_KEY` | S3 access key. | `rustfsadmin` |
| `STORAGE_SECRET_KEY` | S3 secret key. | `rustfsadmin` |
| `STORAGE_REGION` | S3 region. | `us-east-1` |
| `STORAGE_SSL` | Uses HTTPS to talk to the storage. | `false` |
| `PROCESSED_IMAGES_BUCKET` | Target bucket sent to File Processor for the processed images. | `books` |
| `REDIS_HOST` | Redis host, used for rate limiting, the per-domain semaphore and website configuration. | `localhost` |
| `REDIS_PORT` | Redis port. | `6379` |
| `REDIS_PASSWORD` | Redis password. | - |
| `BROWSER_URL` | Browserless WebSocket. When empty, the service launches a local Chromium. | - |
| `BROWSER_POOL_SIZE` | Concurrent browser contexts, for every kind of request together. Minimum `1`. | `2` |
| `CHAPTER_WORKERS` | Chapters processed at once. The browser context is released before the uploads end, so a value slightly above `BROWSER_POOL_SIZE` still helps; far above it, the chapters just wait for a context. The images of each chapter stay in memory until they are uploaded. Minimum `1`. | `4` |
| `CACHE_MAX_SIZE_MB` | Size limit of the intercepted image cache, in MB. Minimum `1`. | `100` |
| `UPLOAD_CONCURRENCY` | Simultaneous uploads to the storage in each chapter, covers, or images job. Minimum `1`. | `4` |
| `FLARESOLVERR_URL` | FlareSolverr address, used for sites with `useFlareSolverr`. If it fails, the job goes on without it and logs a warning, unless the website has just refused the cached clearance: then the job fails. A job also goes on without it for sites whose `proxyUrl` has a username and password: FlareSolverr sometimes skips such a proxy and reaches the site directly. | `http://localhost:8191` |
| `PLAYWRIGHT_DRIVER_PATH` | Directory of an already downloaded Playwright driver, so it is not downloaded again. The production image sets it. | - |
| `LOG_LEVEL` | Log level: `debug`, `info`, `warn` or `error`. | `info` |
| `LOG_FORMAT` | Log format: `json` or `text`. | `json` |
| `OPS_ADDR` | Ops server address. | `:6060` |
| `PPROF_ENABLED` | With `true`, exposes pprof on the ops server. | `false` |
| `SHUTDOWN_GRACE_PERIOD` | Maximum wait for in-flight jobs on shutdown, such as `30s`. Chapters that already have a browser can finish within it; the others run again on the next start. The process may take 5s more to exit, so the container's stop timeout must be longer than both. Minimum `1s`. | `30s` |

### Kafka Topics

| Variable | Direction | Default |
| :--- | :--- | :--- |
| `TOPIC_CHAPTER_REQUESTED` | Input | `scraping.chapter.requested` |
| `TOPIC_NEW_BOOK_REQUESTED` | Input | `scraping.new-book.requested` |
| `TOPIC_UPDATE_BOOK_REQUESTED` | Input | `scraping.update-book.requested` |
| `TOPIC_COVERS_REQUESTED` | Input | `scraping.covers.requested` |
| `TOPIC_IMAGES_REQUESTED` | Input | `scraping.images.requested` |
| `TOPIC_TEST_REQUESTED` | Input | `scraping.test` |
| `TOPIC_CHAPTER_PAGES_EXTRACTED` | Output | `scraping.chapter.pages_extracted` |
| `TOPIC_CHAPTER_COMPLETED` | Output | `scraping.chapter.completed` |
| `TOPIC_CHAPTER_FAILED` | Output | `scraping.chapter.failed` |
| `TOPIC_BOOK_COMPLETED` | Output | `scraping.new-book.completed` |
| `TOPIC_UPDATE_BOOK_COMPLETED` | Output | `scraping.update-book.completed` |
| `TOPIC_BOOK_FAILED` | Output | `scraping.book.failed` |
| `TOPIC_COVERS_COMPLETED` | Output | `scraping.covers.completed` |
| `TOPIC_COVERS_FAILED` | Output | `scraping.covers.failed` |
| `TOPIC_IMAGES_COMPLETED` | Output | `scraping.images.completed` |
| `TOPIC_IMAGE_PROCESSING` | Output | `image.processing.requested` |
| `TOPIC_DLQ` | Output | `scraping.dlq` |

Failure events carry the reason in `error` and the detail in `message`:

| Event | `error` | When |
| :--- | :--- | :--- |
| `scraping.chapter.failed` | `SCRAPE_FAILED` | The chapter page could not be read. |
| `scraping.chapter.failed` | `NO_IMAGES` | No image was found. `scraping.chapter.pages_extracted` is not published either. |
| `scraping.chapter.failed` | `IMAGES_INCOMPLETE` | Some image failed. `scraping.chapter.completed` is only published with every image. |
| `scraping.covers.failed` | `SCRAPE_FAILED` | None of the requested covers was stored. With some of them, `scraping.covers.completed` is published with the ones that worked. |
| `scraping.covers.failed` | `CONFIG_UNAVAILABLE` | The website configuration could not be read. The request also goes to the DLQ. |

- **Chapter order:** chapters finish out of order, but the offset only advances up to the oldest one still running. A chapter already answered that Kafka delivers again, after a restart or a rebalance, is skipped: its `jobId` stays in Redis for 7 days, in `scraper:chapter:answered:<jobId>`.
- **More than one replica:** each partition of `scraping.chapter.requested` is read by a single replica. To split the chapters among `N` replicas, create at least `N` partitions and publish with `chapterId` as the key. With `websiteId`, a large website would use a single replica. The limit per domain applies to all the replicas together.
- **Unregistered website:** cover and standalone image requests with neither `websiteId` nor `websiteConfig` run with an empty configuration. The other requests go to the DLQ.
- **Standalone images:** `scraping.images.completed` repeats the `source` and `format` of the request. Without `source`, it is `CHAPTER`.
- **Test script:** requests on `scraping.test` follow the request-reply protocol of the NestJS Kafka client. The reply goes to the topic and partition in the `kafka_replyTopic` and `kafka_replyPartition` headers, with the same `kafka_correlationId`: the value is the script result as JSON, or the error comes in the `kafka_nest-err` header. Without those headers, the result is only logged. With `context` set to `PAGES`, the script is tested as a `chapterExtractScript`, with the `headers` of the request; with any other value, it runs on the opened page.

# 🤝 Contributors

<a href="https://github.com/gatuno-manga/scrapper/graphs/contributors">
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/contributors/gatuno-manga/scrapper.svg?title=false&preset=transparent&border=false&mode=dark" /><img alt="Contributors" src="https://shieldcn.dev/contributors/gatuno-manga/scrapper.svg?title=false&preset=transparent&border=false&mode=light" /></picture>
</a>

# 📄 License

Distributed under the [MIT](LICENSE) license.
