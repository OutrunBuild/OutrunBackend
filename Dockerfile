FROM node:26-bookworm-slim

ENV NODE_ENV=production
RUN npm install -g pnpm@12.28.0

WORKDIR /app

COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./
COPY patches ./patches
RUN pnpm install --frozen-lockfile --prod

COPY --chown=node:node src ./src
COPY --chown=node:node config ./config
COPY --chown=node:node migrations ./migrations
COPY --chown=node:node deploy ./deploy
RUN mkdir -p /run/outrun && chown node:node /run/outrun

USER node

ENTRYPOINT ["node", "deploy/entrypoint.ts"]
