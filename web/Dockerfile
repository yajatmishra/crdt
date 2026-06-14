# Build the static bundle
FROM node:22-alpine AS build
WORKDIR /src
COPY package.json package-lock.json ./
RUN npm ci
COPY index.html tsconfig.json vite.config.ts ./
COPY src ./src
# vite build only (no vitest/tsc in the image): tests run in CI, and the
# golden-vector corpus lives outside this build context by design.
RUN npx vite build

# Serve it, proxying the WebSocket and API across both server instances
FROM nginx:1.27-alpine
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /src/dist /usr/share/nginx/html
EXPOSE 80
