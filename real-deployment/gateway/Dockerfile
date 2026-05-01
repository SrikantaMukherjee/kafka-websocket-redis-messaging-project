# ── Stage 1: install deps ────────────────────────────────────
# Build context is the repo root (set in docker-compose.yml)
# so COPY paths are relative to messaging-project-at-scale/
FROM node:20-alpine AS deps
WORKDIR /app
COPY real-deployment/gateway/package.json ./
RUN npm install --omit=dev

# ── Stage 2: runtime ─────────────────────────────────────────
FROM node:20-alpine AS runtime
WORKDIR /app

# node_modules from deps stage
COPY --from=deps /app/node_modules ./node_modules

# Gateway source
COPY real-deployment/gateway/src/ ./src/

# Frontend (served at GET /)
COPY frontend/ ./frontend/

# Non-root user for security
RUN addgroup -S appgroup && adduser -S appuser -G appgroup
USER appuser

EXPOSE 3001

CMD ["node", "src/server.js"]
