FROM oven/bun:1.4.2
RUN apt-get update -qq \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends ca-certificates libssl3 \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir /data && chown bun:bun /data
WORKDIR /app
COPY package.json bun.lock* bunfig.toml* ./
RUN bun install
COPY . .
USER bun
CMD ["bun", "x", "durable-actors", "dev", "--no-watch"]
