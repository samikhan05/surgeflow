import { useEffect, useState } from 'react';
import {
  Area,
  AreaChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import { api } from '../api';
import type { CityState } from '../types';

interface SystemViewProps {
  state: CityState;
}

export function SystemView({ state }: SystemViewProps) {
  const [results, setResults] = useState<Record<string, any> | null>(null);

  useEffect(() => {
    api.results().then(setResults).catch(() => {});
  }, []);

  const sim = state.sim_status;
  const spark = state.spark_health;
  const fc = state.forecast_health;

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 16 }}>
      <section className="hero-bento">
        <div className="carbon-card">
          <span
            className="corner-dot"
            style={{ top: 18, right: 18, background: state.kafka_connected ? 'var(--normal)' : 'var(--surge)' }}
          />
          <span className="micro-label" style={{ color: 'var(--orange)' }}>
            Kafka Broker
          </span>
          <span className="display-title" style={{ fontSize: '2.4rem' }}>
            {state.kafka_connected ? 'Connected' : 'Offline'}
          </span>
          <span className="mono" style={{ fontSize: '0.74rem', color: '#94a3b8' }}>
            {state.kafka_messages.toLocaleString()} price msgs
          </span>
        </div>

        <div className="orange-hero-panel" style={{ gridTemplateColumns: 'repeat(3, minmax(0, 1fr))' }}>
          <div className="orange-subtile">
            <span className="micro-label" style={{ opacity: 0.9 }}>
              Simulator
            </span>
            <span className="display-num" style={{ fontSize: '2.6rem' }}>
              {sim ? sim.events_per_sec.toFixed(1) : '0'}
              <span style={{ fontSize: '0.9rem', marginLeft: 4 }}>EV/S</span>
            </span>
          </div>

          <div className="orange-subtile">
            <span className="micro-label" style={{ opacity: 0.9 }}>
              Spark Engine
            </span>
            <span className="display-num" style={{ fontSize: '2.6rem' }}>
              {spark.rows_per_sec ?? '–'}
              <span style={{ fontSize: '0.9rem', marginLeft: 4 }}>R/S</span>
            </span>
          </div>

          <div className="orange-subtile">
            <span className="corner-dot" style={{ bottom: 12, right: 12, background: '#fff' }} />
            <span className="micro-label" style={{ opacity: 0.9 }}>
              Forecast Service
            </span>
            <span className="display-title" style={{ fontSize: '2.1rem' }}>
              {fc.running ? 'Running' : 'Idle'}
            </span>
          </div>
        </div>
      </section>

      {sim && (
        <div className="card">
          <div className="card-header">
            <h3 className="card-title">Live City Fleet</h3>
            <span className="mono" style={{ fontSize: '0.78rem', color: 'var(--text-secondary)' }}>
              {sim.drivers_online} / {sim.drivers_total} online
            </span>
          </div>
          <div className="kpi-grid">
            <div>
              <span className="micro-label" style={{ color: 'var(--normal)' }}>
                Free
              </span>
              <div className="display-num" style={{ fontSize: '2rem' }}>
                {sim.drivers_free}
              </div>
            </div>
            <div>
              <span className="micro-label" style={{ color: '#2563eb' }}>
                On Trip
              </span>
              <div className="display-num" style={{ fontSize: '2rem' }}>
                {sim.drivers_on_trip}
              </div>
            </div>
            <div>
              <span className="micro-label" style={{ color: 'var(--orange)' }}>
                Moving to Surge
              </span>
              <div className="display-num" style={{ fontSize: '2rem' }}>
                {sim.drivers_repositioning}
              </div>
            </div>
            <div>
              <span className="micro-label" style={{ color: 'var(--text-secondary)' }}>
                Riders Waiting
              </span>
              <div className="display-num" style={{ fontSize: '2rem' }}>
                {sim.riders_waiting}
              </div>
            </div>
          </div>

          <details className="clean-details">
            <summary>
              <span>Architecture & Pricing Rule</span>
              <span className="mono" style={{ fontSize: '0.72rem', opacity: 0.7 }}>
                Kafka + Spark 3.5 + ML
              </span>
            </summary>
            <div
              style={{
                display: 'grid',
                gridTemplateColumns: 'repeat(auto-fit, minmax(220px, 1fr))',
                gap: 12,
                marginTop: 10,
                fontSize: '0.8rem',
                color: 'var(--text-secondary)',
              }}
            >
              <div>
                <strong style={{ color: 'var(--text-primary)' }}>1. Ingestion</strong>
                <div>Simulator streams ride requests &amp; 5s driver heartbeats to Kafka.</div>
              </div>
              <div>
                <strong style={{ color: 'var(--text-primary)' }}>2. Spark Windowing</strong>
                <div>60s sliding window (10s slide), 60s watermark, exact event_id dedup.</div>
              </div>
              <div>
                <strong style={{ color: 'var(--text-primary)' }}>3. Pricing &amp; ML</strong>
                <div>Smoothed ratio rule (cap 2.5x) + 60s-ahead gradient boosted forecast.</div>
              </div>
            </div>
          </details>
        </div>
      )}

      {spark.series && spark.series.length > 0 && (
        <div className="card">
          <div className="card-header">
            <h3 className="card-title">Spark Micro-Batch Throughput (rows/s)</h3>
          </div>
          <div style={{ width: '100%', height: 220 }}>
            <ResponsiveContainer width="100%" height="100%">
              <AreaChart data={spark.series} margin={{ top: 8, right: 12, bottom: 0, left: -16 }}>
                <defs>
                  <linearGradient id="sparkGrad" x1="0" y1="0" x2="0" y2="1">
                    <stop offset="0%" stopColor="#ff5500" stopOpacity={0.3} />
                    <stop offset="100%" stopColor="#ff5500" stopOpacity={0} />
                  </linearGradient>
                </defs>
                <CartesianGrid stroke="rgba(20,24,31,0.06)" vertical={false} />
                <XAxis dataKey="batch_id" tick={{ fill: '#8892a4', fontSize: 11 }} />
                <YAxis tick={{ fill: '#8892a4', fontSize: 11 }} />
                <Tooltip
                  contentStyle={{
                    background: '#161a22',
                    color: '#fff',
                    border: 'none',
                    borderRadius: 10,
                    fontSize: 12,
                  }}
                />
                <Area
                  type="monotone"
                  dataKey="processed_rows_per_sec"
                  name="Processed rows/s"
                  stroke="#ff5500"
                  strokeWidth={2.4}
                  fill="url(#sparkGrad)"
                  isAnimationActive={false}
                />
              </AreaChart>
            </ResponsiveContainer>
          </div>
        </div>
      )}

      {results && (
        <div className="kpi-grid">
          {results.load && (
            <div className="card">
              <h3 className="card-title" style={{ marginBottom: 8 }}>
                Load Test
              </h3>
              <div className="display-num" style={{ fontSize: '2.2rem' }}>
                {Math.max(...results.load.map((r: any) => r.events_per_sec)).toLocaleString()}{' '}
                <span style={{ fontSize: '0.9rem', color: 'var(--orange)' }}>EV/S</span>
              </div>
              <span className="mono" style={{ fontSize: '0.76rem', color: 'var(--text-secondary)' }}>
                Max p95: {Math.max(...results.load.map((r: any) => r.latency_p95_s)).toFixed(1)}s
              </span>
            </div>
          )}

          {results.correctness && (
            <div className="card">
              <h3 className="card-title" style={{ marginBottom: 8 }}>
                Correctness
              </h3>
              <div className="display-num" style={{ fontSize: '2.2rem' }}>
                {results.correctness.windows_over_counted}{' '}
                <span style={{ fontSize: '0.9rem', color: 'var(--normal)' }}>DUP ERRORS</span>
              </div>
              <span className="mono" style={{ fontSize: '0.76rem', color: 'var(--text-secondary)' }}>
                {results.correctness.zone_windows} windows ·{' '}
                {results.correctness.price_mean_abs_error.toFixed(3)}x MAE
              </span>
            </div>
          )}

          {results.broker && (
            <div className="card">
              <h3 className="card-title" style={{ marginBottom: 8 }}>
                Broker Recovery
              </h3>
              <div className="display-num" style={{ fontSize: '2.2rem' }}>
                {results.broker.events_lost ?? 0}{' '}
                <span style={{ fontSize: '0.9rem', color: 'var(--normal)' }}>LOST</span>
              </div>
              <span className="mono" style={{ fontSize: '0.76rem', color: 'var(--text-secondary)' }}>
                Recovered in {results.broker.recovery_sec ?? '–'}s
              </span>
            </div>
          )}

          {results.ml && (
            <div className="card">
              <h3 className="card-title" style={{ marginBottom: 8 }}>
                ML Benchmark
              </h3>
              <div className="display-num" style={{ fontSize: '2.2rem', color: 'var(--orange)' }}>
                -{(results.ml.improvement_vs_persistence * 100).toFixed(0)}% MAE
              </div>
              <span className="mono" style={{ fontSize: '0.76rem', color: 'var(--text-secondary)' }}>
                {results.ml.model?.mae?.toFixed(3)} vs {results.ml.baseline_persistence?.mae?.toFixed(3)}
              </span>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
