import http from 'http';
import { logger } from '../utils/logger';

type MetricType = 'counter' | 'gauge';
type Labels = Record<string, string | number>;

interface MetricSeries {
  type: MetricType;
  help: string;
  values: Map<string, { labels: Labels; value: number }>;
}

function serializeLabels(labels: Labels): string {
  const entries = Object.entries(labels).sort(([a], [b]) => a.localeCompare(b));
  if (entries.length === 0) {
    return '';
  }
  const body = entries
    .map(([key, val]) => {
      const escaped = String(val)
        .replace(/\\/g, '\\\\')
        .replace(/\n/g, '\\n')
        .replace(/"/g, '\\"');
      return `${key}="${escaped}"`;
    })
    .join(',');
  return `{${body}}`;
}

/**
 * Lightweight dependency-free Prometheus text-format metrics registry.
 */
export class MetricsRegistry {
  private readonly series = new Map<string, MetricSeries>();

  private ensureMetric(name: string, type: MetricType, help: string): MetricSeries {
    let metric = this.series.get(name);
    if (!metric) {
      metric = { type, help, values: new Map() };
      this.series.set(name, metric);
    }
    return metric;
  }

  incrementCounter(name: string, help: string, labels: Labels = {}, delta = 1): void {
    const metric = this.ensureMetric(name, 'counter', help);
    const key = serializeLabels(labels);
    const existing = metric.values.get(key);
    metric.values.set(key, {
      labels,
      value: (existing?.value ?? 0) + delta,
    });
  }

  setGauge(name: string, help: string, value: number, labels: Labels = {}): void {
    const metric = this.ensureMetric(name, 'gauge', help);
    const key = serializeLabels(labels);
    metric.values.set(key, { labels, value });
  }

  renderPrometheus(): string {
    const lines: string[] = [];
    for (const [name, metric] of this.series.entries()) {
      lines.push(`# HELP ${name} ${metric.help}`);
      lines.push(`# TYPE ${name} ${metric.type}`);
      for (const [labelKey, entry] of metric.values.entries()) {
        lines.push(`${name}${labelKey} ${entry.value}`);
      }
    }
    return `${lines.join('\n')}\n`;
  }
}

export const metrics = new MetricsRegistry();

export function startMetricsServer(
  port: number,
  serviceName: string,
  beforeScrape?: () => Promise<void>,
): http.Server | null {
  if (port <= 0) {
    return null;
  }

  const server = http.createServer(async (req, res) => {
    if (req.url === '/metrics') {
      try {
        if (beforeScrape) {
          await beforeScrape();
        }
        res.writeHead(200, { 'Content-Type': 'text/plain; version=0.0.4; charset=utf-8' });
        res.end(metrics.renderPrometheus());
      } catch (err) {
        logger.warn('Metrics scrape hook failed', { serviceName, err });
        res.writeHead(500, { 'Content-Type': 'text/plain' });
        res.end('metrics unavailable\n');
      }
      return;
    }

    if (req.url === '/healthz') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ status: 'ok', service: serviceName }));
      return;
    }

    res.writeHead(404);
    res.end();
  });

  server.listen(port, () => {
    logger.info('Metrics HTTP endpoint listening', { serviceName, port });
  });

  return server;
}
