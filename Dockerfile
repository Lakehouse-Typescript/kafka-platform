FROM node:22-bookworm-slim AS build

WORKDIR /workspace
COPY package.json package-lock.json ./
RUN npm ci

COPY . .
RUN npm run build
RUN npm prune --omit=dev

FROM node:22-bookworm-slim

ENV NODE_ENV=production
ENV KAFKA_DATA_DIR=/var/lib/kafka

WORKDIR /app
COPY package.json ./package.json
COPY --from=build /workspace/node_modules ./node_modules
COPY --from=build /workspace/dist ./dist
COPY --chmod=755 scripts/docker/local-stack-entrypoint.sh /usr/local/bin/kafka-local-entrypoint

RUN apt-get update \
  && apt-get install -y --no-install-recommends openssl \
  && rm -rf /var/lib/apt/lists/* \
  && mkdir -p /var/lib/kafka \
  && chown node:node /var/lib/kafka

USER node
ENTRYPOINT ["/usr/local/bin/kafka-local-entrypoint"]
