FROM node:24-alpine AS build

WORKDIR /web
COPY package.json package-lock.json ./
RUN npm ci
COPY index.html vite.config.js ./
COPY nginx.conf ./
COPY src ./src
ARG VITE_API_BASE_URL=
ENV VITE_API_BASE_URL=${VITE_API_BASE_URL}
RUN npm run build \
    && node -e "const fs = require('node:fs'); const value = process.env.VITE_API_BASE_URL.trim(); const url = value ? new URL(value) : null; if (url && (!['http:', 'https:'].includes(url.protocol) || url.username || url.password)) throw new Error('VITE_API_BASE_URL must be an HTTP(S) URL without credentials'); const template = fs.readFileSync('/web/nginx.conf', 'utf8'); const token = '__API_CSP_ORIGIN__'; if (!template.includes(token)) throw new Error('Nginx CSP origin placeholder is missing'); fs.writeFileSync('/web/nginx.conf.generated', template.replaceAll(token, url ? url.origin : ''));"

FROM nginxinc/nginx-unprivileged:stable-alpine
COPY --from=build /web/nginx.conf.generated /etc/nginx/conf.d/default.conf
COPY --from=build /web/dist /usr/share/nginx/html
USER 101
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD wget -qO- http://127.0.0.1:8080/healthz >/dev/null || exit 1
