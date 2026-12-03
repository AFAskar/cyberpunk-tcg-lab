FROM node:22-alpine

WORKDIR /app

COPY package.json ./
COPY data ./data
COPY public ./public
COPY src ./src
COPY sim ./sim

RUN mkdir -p /data && chown -R node:node /app /data

USER node

ENV NODE_ENV=production \
    PORT=3000 \
    HOST=0.0.0.0 \
    DATA_DIR=/data

EXPOSE 3000
VOLUME ["/data"]

CMD ["node", "src/server.mjs"]
