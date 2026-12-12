# Build stage: compile TypeScript with dev dependencies present.
FROM node:20-alpine AS build
WORKDIR /app
COPY package.json package-lock.json tsconfig.json ./
RUN npm ci
COPY src ./src
RUN npm run build

# Runtime stage: production dependencies and compiled output only.
FROM node:20-alpine
WORKDIR /app
ENV NODE_ENV=production

COPY package.json package-lock.json ./
RUN npm ci --omit=dev && npm cache clean --force

COPY --from=build /app/dist ./dist
COPY public ./public

# The log lives on a volume, so queue data outlives the container.
ENV DATA_DIR=/data
ENV PORT=4000
# Listen on all interfaces inside the container; docker-compose publishes to loopback only.
ENV HOST=0.0.0.0
VOLUME ["/data"]
EXPOSE 4000

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s \
  CMD node -e "fetch('http://localhost:4000/health').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

CMD ["node", "dist/src/server.js"]
