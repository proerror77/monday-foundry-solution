# The engine is installed from the vendored, digest-checked package. The solution is baked in, so a
# running container can only ever serve the definition it was built with.
ARG NODE_IMAGE=node:22.22.3-bookworm-slim@sha256:e21fc383b50d5347dc7a9f1cae45b8f4e2f0d39f7ade28e4eef7d2934522b752
FROM ${NODE_IMAGE} AS dependencies
WORKDIR /app
COPY package.json package-lock.json .npmrc ./
COPY vendor ./vendor
COPY scripts/verify-vendor.mjs ./scripts/
RUN node scripts/verify-vendor.mjs > engine.json && npm ci --omit=dev

FROM ${NODE_IMAGE}
ENV NODE_ENV=production
WORKDIR /app
COPY --from=dependencies /app/node_modules ./node_modules
COPY --from=dependencies /app/engine.json ./
COPY package.json ./
ARG SOLUTION=solution
COPY ${SOLUTION} ./solution
COPY access ./access
COPY docker/run.mjs docker/bootstrap.mjs docker/inventory.mjs docker/edit-policy-service.mjs ./docker/
ARG BUILD
ENV MONDAY_IMAGE_BUILD=${BUILD}
# Input snapshots of Data Connections. A named volume mounted here starts out owned by the engine's user.
RUN mkdir -p /var/lib/monday/snapshots && chown node:node /var/lib/monday/snapshots
USER node
ENTRYPOINT ["node", "/app/docker/run.mjs"]
