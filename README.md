<p align="center"><img alt="Gatuno Scraper logo" src=".github/assets/logo.svg" width="96" /></p>

<h1 align="center">Gatuno Scraper</h1>

<p align="center">Scraping de mangás em Go com Playwright, Kafka e S3</p>

<p align="center"><b>Português (BR)</b> · <a href="README.en.md">English</a></p>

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

# 📖 Sobre

O Gatuno Scraper é o serviço do Gatuno que coleta as obras nos sites de origem. Ele consome pedidos pelo Kafka, abre as páginas num Chromium controlado pelo Playwright (local ou num [Browserless](https://github.com/browserless/browserless) via CDP), extrai capítulos, capas e informações das obras, envia as imagens brutas para um storage compatível com S3 e publica um evento de conclusão. O serviço não tem banco de dados: a configuração de cada site vem embutida no pedido ou é lida do Redis, na chave `website:config:<id>`.

- **Pedidos:** capítulo, obra nova, atualização de obra, capas, imagens avulsas e script de teste, cada um com o seu tópico e o seu consumer group.
- **Navegação:** scripts antes e depois do carregamento, cookies, `localStorage` e `sessionStorage` injetados, filtros de URL e interceptação de rede para reaproveitar as imagens que o navegador já baixou, com cache limitado por `CACHE_MAX_SIZE_MB`. Nos sites com `useScreenshotMode`, cada elemento do seletor de imagens é capturado como PNG, para páginas desenhadas em `<canvas>`.
- **Concorrência:** até `CHAPTER_WORKERS` capítulos ao mesmo tempo, e um site com até 2000 capítulos na fila não atrasa os outros. Rate limit e semáforo distribuídos no Redis, com no máximo `concurrencyLimit` navegadores por domínio (dois, se o site não definir), e pool de contextos do navegador limitado por `BROWSER_POOL_SIZE`.
- **Imagens:** cada imagem vai para o bucket indicado no pedido, com um ID UUIDv7, e gera um pedido em `image.processing.requested` para o [Gatuno File Processor](https://github.com/gatuno-manga/file-processor) gravar a versão processada no bucket `PROCESSED_IMAGES_BUCKET`.
- **Operação:** mensagens inválidas vão para a dead-letter queue com o payload redigido, o encerramento espera os jobs em andamento, os logs são estruturados e um servidor de operação expõe health checks, métricas Prometheus e pprof opcional.

# 💻 Como iniciar

### Requisitos

- [Docker](https://docs.docker.com/get-started/get-docker/) com Docker Compose (opção Docker)
- [Go](https://go.dev/dl/) 1.26.3 ou superior (execução local)
- Um broker [Apache Kafka](https://kafka.apache.org/downloads), um [Redis](https://redis.io/downloads/) e um storage compatível com S3, como o [MinIO](https://min.io/download), acessíveis pelo serviço

### Instalação

1. Clone o repositório:

   ```sh
   git clone https://github.com/gatuno-manga/scrapper.git
   ```

2. Entre no diretório do projeto:

   ```sh
   cd scrapper
   ```

#### Opção 1: Docker

3. Crie o `.env` a partir do exemplo:

   ```sh
   cp .env.example .env
   ```

   Dentro do container, `localhost` é o próprio container: troque `KAFKA_BROKERS`, `REDIS_HOST` e `STORAGE_ENDPOINT` por endereços alcançáveis na rede `gatuno_gatuno-net`. Os dois Compose já sobrescrevem `BROWSER_URL` e `FLARESOLVERR_URL`.

4. Suba os containers. O Compose de desenvolvimento usa a rede externa `gatuno_gatuno-net`. Se ela ainda não existir, crie com `docker network create gatuno_gatuno-net`.

   ```sh
   docker compose -f docker-compose.prod.yml up -d --build   # imagem de produção
   docker compose -f docker-compose.dev.yml up --build --watch   # desenvolvimento com hot reload (Air)
   ```

   O servidor de operação fica em `localhost:6060`. Em produção, a porta só é publicada no loopback do host.

#### Opção 2: Execução local

3. Crie o `.env` a partir do exemplo. O serviço carrega o `.env` do diretório atual, e as variáveis ausentes usam os padrões da tabela abaixo.

   ```sh
   cp .env.example .env
   ```

4. Escolha o navegador. Com `BROWSER_URL` preenchido, o serviço se conecta a um Browserless; o do Compose de desenvolvimento atende em `ws://localhost:3002`:

   ```sh
   docker compose -f docker-compose.dev.yml up -d browserless
   ```

   Com `BROWSER_URL` vazio, o serviço abre um Chromium local, que precisa ser instalado antes:

   ```sh
   go run github.com/mxschmitt/playwright-go/cmd/playwright install --with-deps
   ```

   Para sites com `useFlareSolverr`, suba também o FlareSolverr, que atende em `http://localhost:8191`:

   ```sh
   docker compose -f docker-compose.dev.yml up -d flaresolverr
   ```

5. Baixe as dependências e inicie o serviço:

   ```sh
   go mod download
   go run ./cmd/scraper
   ```

# 🧪 CLI de teste

A CLI roda o scraper direto, sem Kafka, Redis nem S3, e imprime o resultado no terminal. Ela também lê o `.env`, então usa o Browserless de `BROWSER_URL` ou, sem ele, o Chromium local.

```sh
# Capítulo: título e imagens a partir de seletores CSS
go run ./cmd/cli -mode chapter -url "https://example.com/manga/c1" -title-sel "h1" -images-sel ".content img" -bypass

# Obra: executa o script de extração na página da obra
go run ./cmd/cli -mode book -url "https://example.com/manga/m1" -script "(() => ({ title: document.title, chapters: [] }))()"

# Script avulso
go run ./cmd/cli -mode test -url "https://example.com" -script "document.title"
go run ./cmd/cli -mode test -url "https://example.com" -script "document.title" -flaresolverr

# Capítulo a partir de um pedido em JSON, no mesmo formato do tópico de capítulos
go run ./cmd/cli -mode json -file request.json
```

`-bypass` ativa a espera do desafio do Cloudflare; no modo `json`, valem as opções do `websiteConfig` do pedido. `-flaresolverr`, só no modo `test`, resolve o desafio com o FlareSolverr de `FLARESOLVERR_URL`.

# 🔌 Capítulos por API

Um site com `chapterExtractScript` na configuração tem as imagens dos capítulos obtidas pela API dele, sem carregar nem rolar a página:

```js
async ({ targetUrl }) => {
  const id = new URL(targetUrl).pathname.split('/').pop();
  const response = await fetch('https://api.example.com/chapters/' + id);
  const { pages } = await response.json();
  return pages.map((page) => 'https://cdn.example.com/' + page);
}
```

- **Contrato:** a função recebe `{ targetUrl }`, a URL do capítulo, e devolve a lista de URLs absolutas (`http` ou `https`) das imagens, na ordem de leitura. Qualquer outro resultado, um erro ou mais de 60 s falham o capítulo com `SCRAPE_FAILED`; uma lista vazia, com `NO_IMAGES`.
- **Ambiente:** o script roda no navegador, em uma página vazia no endereço do capítulo. Nenhuma requisição vai para esse endereço, e o CORS está desligado.
- **O que vale do site:** `headers`, `cookies`, `proxyUrl` e `useFlareSolverr` valem para as chamadas do script e para o download das imagens. Para o `fetch` enviar cookies a outra origem, use `credentials: 'include'`. As opções de página (`selector`, `preScript`, `posScript`, `localStorage`, `sessionStorage`, `useScreenshotMode` e `useNetworkInterception`) são ignoradas, e o título do capítulo vai vazio.

Para experimentar sem o resto do sistema, use o modo `json` da CLI com o script em `websiteConfig.chapterExtractScript`.

# 🖼️ Download das Imagens

Cada site pode ajustar o download das suas imagens com estes campos opcionais da configuração. Sem eles, ou com um valor fora do intervalo, vale o padrão:

| Campo | Descrição | Padrão |
| :--- | :--- | :--- |
| `rateLimitPerSecond` | Imagens por segundo em cada domínio, somando todas as instâncias. Maior que `0`. | `3` |
| `rateLimitBurst` | Imagens que podem sair de uma vez antes de esse ritmo valer. Maior que `0`. | `5` |
| `downloadJitterMs` | Maior espera aleatória antes de cada imagem, em ms; `0` tira a espera. | entre 200 e 700 ms |
| `useDirectImageDownload` | Baixa as imagens direto pelo Go, com os headers, os cookies e o proxy do site, sem passar pelo Playwright. Na primeira falha, o resto do capítulo volta para o Playwright. É ignorado com `useFlareSolverr` ou `cloudflareBypass`. | `false` |

Cada capítulo baixa até 5 imagens ao mesmo tempo. Dois sites com limites diferentes no mesmo domínio não dividem o limite: os ritmos se somam.

# 🩺 Health, métricas e profiling

O serviço sempre sobe um servidor HTTP de operação ao lado dos consumers do Kafka, em `OPS_ADDR` (`:6060` por padrão):

| Rota | Função |
| :--- | :--- |
| `GET /healthz` | Liveness: o processo está de pé, sem checar dependências. |
| `GET /readyz` | Readiness: checa Redis, navegador e Kafka e responde `503` se algum estiver inacessível. |
| `GET /metrics` | Métricas Prometheus, com o prefixo `scraper_`. |
| `/debug/pprof/*` | pprof, só com `PPROF_ENABLED=true`. |

O pprof não tem autenticação: nunca exponha essa porta publicamente.

```sh
PPROF_ENABLED=true go run ./cmd/scraper
go tool pprof -http=:8080 http://localhost:6060/debug/pprof/heap
```

# ⚙️ Variáveis de Ambiente

| Variável | Descrição | Padrão |
| :--- | :--- | :--- |
| `COMPOSE_FILE` | Arquivo usado pelo `docker compose` quando o comando não recebe `-f`. O `.env.example` aponta para o de desenvolvimento. | - |
| `KAFKA_BROKERS` | Brokers Kafka separados por vírgula. | `localhost:9092` |
| `KAFKA_GROUP_ID` | Prefixo dos consumer groups. Cada tópico de entrada usa `<prefixo>-chapter`, `<prefixo>-newbook` e assim por diante. | `scraper-microservice` |
| `KAFKA_WRITE_TIMEOUT` | Timeout de escrita no Kafka, em segundos. | `10` |
| `KAFKA_READ_TIMEOUT` | Timeout de leitura no Kafka, em segundos. | `10` |
| `KAFKA_REQUIRED_ACKS` | Confirmações exigidas na publicação: `-1` (todas as réplicas), `0` ou `1` (só o líder). | `1` |
| `KAFKA_ALLOW_AUTO_TOPIC_CREATION` | Com `true`, o producer cria tópicos que não existem. Use só em desenvolvimento. | `false` |
| `STORAGE_ENDPOINT` | Endpoint do storage compatível com S3 (RustFS, MinIO, AWS). O prefixo `http://` ou `https://` é removido. | `localhost:9000` |
| `STORAGE_ACCESS_KEY` | Chave de acesso do S3. | `rustfsadmin` |
| `STORAGE_SECRET_KEY` | Chave secreta do S3. | `rustfsadmin` |
| `STORAGE_REGION` | Região do S3. | `us-east-1` |
| `STORAGE_SSL` | Usa HTTPS para falar com o storage. | `false` |
| `PROCESSED_IMAGES_BUCKET` | Bucket de destino informado ao File Processor para as imagens processadas. | `books` |
| `REDIS_HOST` | Host do Redis, usado no rate limit, no semáforo por domínio e na configuração dos sites. | `localhost` |
| `REDIS_PORT` | Porta do Redis. | `6379` |
| `REDIS_PASSWORD` | Senha do Redis. | - |
| `BROWSER_URL` | WebSocket do Browserless. Vazio, o serviço abre um Chromium local. | - |
| `BROWSER_POOL_SIZE` | Contextos de navegador simultâneos, somando todos os tipos de pedido. Mínimo `1`. | `2` |
| `CHAPTER_WORKERS` | Capítulos processados ao mesmo tempo. O contexto do navegador é liberado antes do fim dos uploads, então um valor pouco acima de `BROWSER_POOL_SIZE` ainda ajuda; muito acima, os capítulos só esperam por um contexto. As imagens de cada capítulo ficam na memória até o upload. Mínimo `1`. | `4` |
| `CACHE_MAX_SIZE_MB` | Limite do cache de imagens interceptadas, em MB. Mínimo `1`. | `100` |
| `UPLOAD_CONCURRENCY` | Uploads simultâneos para o armazenamento em cada job de capítulo, capas ou imagens. Mínimo `1`. | `4` |
| `FLARESOLVERR_URL` | Endereço do FlareSolverr, usado nos sites com `useFlareSolverr`. Se ele falhar, o job segue sem ele e registra um aviso, a não ser que o site tenha acabado de recusar a liberação em cache: aí o job falha. O job também segue sem ele nos sites cujo `proxyUrl` tem usuário e senha: o FlareSolverr às vezes ignora esse proxy e acessa o site direto. | `http://localhost:8191` |
| `PLAYWRIGHT_DRIVER_PATH` | Diretório de um driver do Playwright já baixado, para não baixar de novo. A imagem de produção define esse valor. | - |
| `LOG_LEVEL` | Nível de log: `debug`, `info`, `warn` ou `error`. | `info` |
| `LOG_FORMAT` | Formato do log: `json` ou `text`. | `json` |
| `OPS_ADDR` | Endereço do servidor de operação. | `:6060` |
| `PPROF_ENABLED` | Com `true`, expõe o pprof no servidor de operação. | `false` |
| `SHUTDOWN_GRACE_PERIOD` | Tempo máximo de espera pelos jobs em andamento no encerramento, como `30s`. Os capítulos que já abriram o navegador podem terminar nesse prazo; os demais são refeitos na próxima execução. O processo pode levar mais 5s para sair, então o prazo de parada do contêiner precisa ser maior que a soma dos dois. Mínimo `1s`. | `30s` |

### Tópicos Kafka

| Variável | Direção | Padrão |
| :--- | :--- | :--- |
| `TOPIC_CHAPTER_REQUESTED` | Entrada | `scraping.chapter.requested` |
| `TOPIC_NEW_BOOK_REQUESTED` | Entrada | `scraping.new-book.requested` |
| `TOPIC_UPDATE_BOOK_REQUESTED` | Entrada | `scraping.update-book.requested` |
| `TOPIC_COVERS_REQUESTED` | Entrada | `scraping.covers.requested` |
| `TOPIC_IMAGES_REQUESTED` | Entrada | `scraping.images.requested` |
| `TOPIC_TEST_REQUESTED` | Entrada | `scraping.test` |
| `TOPIC_CHAPTER_PAGES_EXTRACTED` | Saída | `scraping.chapter.pages_extracted` |
| `TOPIC_CHAPTER_COMPLETED` | Saída | `scraping.chapter.completed` |
| `TOPIC_CHAPTER_FAILED` | Saída | `scraping.chapter.failed` |
| `TOPIC_BOOK_COMPLETED` | Saída | `scraping.new-book.completed` |
| `TOPIC_UPDATE_BOOK_COMPLETED` | Saída | `scraping.update-book.completed` |
| `TOPIC_BOOK_FAILED` | Saída | `scraping.book.failed` |
| `TOPIC_COVERS_COMPLETED` | Saída | `scraping.covers.completed` |
| `TOPIC_COVERS_FAILED` | Saída | `scraping.covers.failed` |
| `TOPIC_IMAGES_COMPLETED` | Saída | `scraping.images.completed` |
| `TOPIC_IMAGE_PROCESSING` | Saída | `image.processing.requested` |
| `TOPIC_DLQ` | Saída | `scraping.dlq` |

Os eventos de falha trazem o motivo em `error` e o detalhe em `message`:

| Evento | `error` | Quando |
| :--- | :--- | :--- |
| `scraping.chapter.failed` | `SCRAPE_FAILED` | A página do capítulo não pôde ser lida. |
| `scraping.chapter.failed` | `NO_IMAGES` | Nenhuma imagem foi encontrada. `scraping.chapter.pages_extracted` também não é publicado. |
| `scraping.chapter.failed` | `IMAGES_INCOMPLETE` | Alguma imagem falhou. `scraping.chapter.completed` só é publicado com todas as imagens. |
| `scraping.covers.failed` | `SCRAPE_FAILED` | Nenhuma das capas pedidas foi gravada. Com parte delas, sai `scraping.covers.completed` com as que deram certo. |
| `scraping.covers.failed` | `CONFIG_UNAVAILABLE` | A configuração do site não pôde ser lida. O pedido também vai para a DLQ. |

- **Ordem dos capítulos:** os capítulos terminam fora de ordem, mas o offset só avança até o mais antigo ainda em andamento. Um capítulo já respondido que o Kafka entregue de novo, depois de um reinício ou de um rebalanceamento, é ignorado: o `jobId` fica 7 dias no Redis, em `scraper:chapter:answered:<jobId>`.
- **Mais de uma réplica:** cada partição de `scraping.chapter.requested` é lida por uma só réplica. Para dividir os capítulos entre `N` réplicas, crie ao menos `N` partições e publique com `chapterId` como chave. Com `websiteId`, um site grande ocuparia uma única réplica. O limite por domínio vale para a soma das réplicas.
- **Site não cadastrado:** pedidos de capas e de imagens avulsas sem `websiteId` nem `websiteConfig` rodam com uma configuração vazia. Os demais pedidos vão para a DLQ.
- **Imagens avulsas:** `scraping.images.completed` repete o `source` e o `format` do pedido. Sem `source`, vale `CHAPTER`.
- **Script de teste:** o pedido em `scraping.test` segue o request-reply do cliente Kafka do NestJS. A resposta vai para o tópico e a partição dos headers `kafka_replyTopic` e `kafka_replyPartition`, com o mesmo `kafka_correlationId`: o valor é o resultado do script em JSON, ou o erro vem no header `kafka_nest-err`. Sem esses headers, o resultado só vai para o log. Com `context` igual a `PAGES`, o script é testado como um `chapterExtractScript`, com os `headers` do pedido; com outro valor, ele roda na página aberta.

# 🤝 Contribuidores

<a href="https://github.com/gatuno-manga/scrapper/graphs/contributors">
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/contributors/gatuno-manga/scrapper.svg?title=false&preset=transparent&border=false&mode=dark" /><img alt="Contribuidores" src="https://shieldcn.dev/contributors/gatuno-manga/scrapper.svg?title=false&preset=transparent&border=false&mode=light" /></picture>
</a>

# 📄 Licença

Distribuído sob a licença [MIT](LICENSE).
