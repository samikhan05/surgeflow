import {
  Bar,
  BarChart,
  CartesianGrid,
  Legend,
  ReferenceLine,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import type { CityState } from '../types';

interface ForecastViewProps {
  state: CityState;
}

export function ForecastView({ state }: ForecastViewProps) {
  const rows = [...state.zones]
    .sort((a, b) => (b.forecast ?? b.multiplier) - (a.forecast ?? a.multiplier))
    .map((z) => ({
      zone: z.zone,
      now: z.multiplier,
      forecast: z.forecast ?? z.multiplier,
      delta: z.forecast != null ? +(z.forecast - z.multiplier).toFixed(2) : 0,
    }));

  const fh = state.forecast_health;

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 16 }}>
      <section className="hero-bento">
        <div className="carbon-card">
          <span className="corner-dot" style={{ top: 18, right: 18, background: 'var(--orange)' }} />
          <span className="micro-label" style={{ color: 'var(--orange)' }}>
            Live MAE
          </span>
          <span className="display-num" style={{ fontSize: '3.4rem' }}>
            {fh.mae != null ? fh.mae.toFixed(3) : '–'}
            <span style={{ fontSize: '1.3rem', color: 'var(--orange)' }}>x</span>
          </span>
          <span className="mono" style={{ fontSize: '0.74rem', color: '#94a3b8' }}>
            {fh.running ? 'Model Active · 60s horizon' : 'Warming up'}
          </span>
        </div>

        <div className="orange-hero-panel" style={{ gridTemplateColumns: 'repeat(3, minmax(0, 1fr))' }}>
          <div className="orange-subtile">
            <span className="micro-label" style={{ opacity: 0.9 }}>
              Persistence MAE
            </span>
            <span className="display-num" style={{ fontSize: '2.8rem' }}>
              {fh.persistence_mae != null ? fh.persistence_mae.toFixed(3) : '–'}
            </span>
          </div>

          <div className="orange-subtile">
            <span className="micro-label" style={{ opacity: 0.9 }}>
              Rising Zones
            </span>
            <span className="display-num" style={{ fontSize: '2.8rem' }}>
              {rows.filter((r) => r.delta >= 0.2).length}
            </span>
          </div>

          <div className="orange-subtile">
            <span className="corner-dot" style={{ bottom: 12, right: 12, background: '#fff' }} />
            <span className="micro-label" style={{ opacity: 0.9 }}>
              Cooling Zones
            </span>
            <span className="display-num" style={{ fontSize: '2.8rem' }}>
              {rows.filter((r) => r.delta <= -0.2).length}
            </span>
          </div>
        </div>
      </section>

      <div className="split-2">
        <div className="card">
          <div className="card-header">
            <h3 className="card-title">Current vs +1h Forecast</h3>
          </div>
          <div style={{ width: '100%', height: 390 }}>
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={rows} layout="vertical" margin={{ top: 4, right: 16, bottom: 4, left: 20 }}>
                <CartesianGrid stroke="rgba(20,24,31,0.06)" horizontal={false} />
                {/* start at 0 so a zone at 1.0x (no surge) still gets a visible bar */}
                <XAxis
                  type="number"
                  domain={[0, 2.5]}
                  ticks={[0, 0.5, 1, 1.5, 2, 2.5]}
                  tickFormatter={(v: number) => `${v}x`}
                  tick={{ fill: '#8892a4', fontSize: 11 }}
                />
                <YAxis
                  type="category"
                  dataKey="zone"
                  width={84}
                  tick={{ fill: '#14181f', fontSize: 12, fontWeight: 600 }}
                />
                <Tooltip
                  contentStyle={{
                    background: '#161a22',
                    color: '#fff',
                    border: 'none',
                    borderRadius: 10,
                    fontSize: 12,
                  }}
                />
                <Legend />
                <ReferenceLine
                  x={1}
                  stroke="#8892a4"
                  strokeDasharray="4 4"
                  label={{ value: 'normal', position: 'top', fill: '#8892a4', fontSize: 10 }}
                />
                <Bar dataKey="now" name="Now" fill="#161a22" radius={[0, 6, 6, 0]} isAnimationActive={false} />
                <Bar dataKey="forecast" name="+1h Forecast" fill="#ff5500" radius={[0, 6, 6, 0]} isAnimationActive={false} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>

        <div className="card" style={{ padding: 0, overflow: 'hidden' }}>
          <div className="card-header" style={{ padding: '16px 18px 8px', marginBottom: 0 }}>
            <h3 className="card-title">Zone Outlook</h3>
          </div>
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Zone</th>
                  <th>Now</th>
                  <th>+1h</th>
                  <th>Delta</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((r) => (
                  <tr key={r.zone}>
                    <td style={{ fontWeight: 600 }}>{r.zone}</td>
                    <td className="mono">{r.now.toFixed(1)}x</td>
                    <td className="mono" style={{ color: 'var(--orange)', fontWeight: 600 }}>
                      {r.forecast.toFixed(1)}x
                    </td>
                    <td>
                      <span
                        className={`badge ${
                          r.delta >= 0.2
                            ? 'badge-surge'
                            : r.delta <= -0.2
                            ? 'badge-normal'
                            : 'badge-forecast'
                        }`}
                      >
                        {r.delta >= 0 ? '+' : ''}
                        {r.delta.toFixed(1)}x
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </div>
  );
}
