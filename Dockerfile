FROM node:20-slim
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg ca-certificates fonts-noto-core fonts-dejavu-core && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY server.js .
ENV PORT=8080 MAX_SESSIONS=1 MAX_LIVE_MS=86400000
EXPOSE 8080
CMD ["node","server.js"]
