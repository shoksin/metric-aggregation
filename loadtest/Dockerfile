FROM grafana/k6:2.4.0 AS k6
FROM node:24.22.3-alpine
WORKDIR /loadtest
COPY --from=k6 /usr/bin/k6 /usr/local/bin/k6
COPY workload.mjs ingest.js measurement.mjs verify.mjs run.mjs compare.js compare.mjs compare-report.mjs demo-compare.mjs ./
ENTRYPOINT ["node", "/loadtest/run.mjs"]
