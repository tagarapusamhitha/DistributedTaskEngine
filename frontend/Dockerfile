FROM node:24-alpine AS build

WORKDIR /web
COPY package.json package-lock.json ./
RUN npm ci
COPY index.html vite.config.js ./
COPY src ./src
ARG VITE_API_BASE_URL=
ENV VITE_API_BASE_URL=${VITE_API_BASE_URL}
RUN npm run build \
    && node -e "const fs = require('node:fs'); const value = process.env.VITE_API_BASE_URL.trim(); const url = value ? new URL(value) : null; if (url && (!['http:', 'https:'].includes(url.protocol) || url.username || url.password)) throw new Error('VITE_API_BASE_URL must be an HTTP(S) URL without credentials'); fs.writeFileSync('/web/api-csp-origin.txt', url ? url.origin : '');"

FROM nginxinc/nginx-unprivileged:stable-alpine
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /web/dist /usr/share/nginx/html
COPY --from=build /web/api-csp-origin.txt /tmp/api-csp-origin
RUN api_origin="$(cat /tmp/api-csp-origin)" \
    && sed -i "s|__API_CSP_ORIGIN__|${api_origin}|" /etc/nginx/conf.d/default.conf \
    && rm /tmp/api-csp-origin
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD wget -qO- http://127.0.0.1:8080/healthz >/dev/null || exit 1
