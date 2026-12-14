FROM node:22-alpine

ENV NODE_ENV=production \
    NODE_OPTIONS=--max-old-space-size=128 \
    BRIDGE_PORT=8080 \
    BRIDGE_HOST=:: \
    BRIDGE_STATE_FILE=/tmp/usage.json

WORKDIR /app
COPY package.json bridge.js ./

USER node
EXPOSE 8080

CMD ["node", "bridge.js"]
