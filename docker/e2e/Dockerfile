FROM oven/bun:latest

WORKDIR /app

COPY package.json .
RUN bun install

COPY resp.ts index.test.ts parity.ts parity-baseline.json parity-valkey.ts parity-valkey-baseline.json ./

CMD ["bun", "test"]
