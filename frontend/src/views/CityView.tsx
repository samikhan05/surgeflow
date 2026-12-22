import { useEffect, useMemo, useState } from 'react';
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
import { AnimatedNumber } from '../components/AnimatedNumber';
import { CityMap, type RouteLine } from '../components/CityMap';
import { Sparkline } from '../components/Sparkline';
import type { CityState, ZoneShape } from '../types';

interface CityViewProps {
  state: CityState;
  zoneShapes: ZoneShape[];
  onSelectCar?: (driverId: string) => void;
}

export function CityView({ state, zoneShapes, onSelectCar }: CityViewProps) {
  const [selectedZone, setSelectedZone] = useState<string>('Blue Area');
  const [showCars, setShowCars] = useState(true);
  const [showRequests, setShowRequests] = useState(false);
  const [showMoves, setShowMoves] = useState(true);
  const [showRoads, setShowRoads] = useState(true);
  const [history, setHistory] = useState<
    { time: string; multiplier: number; target: number; requests: number; drivers: number }[]
  >([]);

  useEffect(() => {
    let active = true;
    api
      .history(selectedZone)
      .then((res) => {
        if (active) setHistory(res.series);
      })
      .catch(() => {});
    return () => {
      active = false;
    };
  }, [selectedZone, state.timestamp_ms]);

  const routes: RouteLine[] = useMemo(() => {
    if (!showMoves) return [];
    const shapeMap = new Map(zoneShapes.map((z) => [z.name, z]));
    return state.rebalance_moves
      .map((m) => {
        const a = shapeMap.get(m.from);
        const b = shapeMap.get(m.to);
        if (!a || !b) return null;
        return {
          from: [a.lat, a.lon] as [number, number],
          to: [b.lat, b.lon] as [number, number],
          color: '#ff5500',
          dashed: true,
          label: `${m.from} → ${m.to} · ${m.drivers} drivers (+PKR ${m.gain_pkr})`,
        };
      })
      .filter(Boolean) as RouteLine[];
  }, [showMoves, state.rebalance_moves, zoneShapes]);

  const k = state.kpis;
  const activeZone = state.zones.find((z) => z.zone === selectedZone);

  return (
    <>
      {k && (
        <section className="hero-bento anim-enter">
          {/* Matte Carbon Hero Card */}
          <div className="carbon-card">
            <span className="corner-dot" style={{ top: 18, right: 18, background: 'var(--orange)' }} />
            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
              <span className="micro-label" style={{ color: 'var(--orange)' }}>
                Avg Surge
              </span>
              <span className="mono" style={{ fontSize: '0.75rem', color: '#94a3b8' }}>
                {k.avg_delta >= 0 ? '+' : ''}
                {k.avg_delta.toFixed(2)}x
              </span>
            </div>
            <div style={{ display: 'flex', alignItems: 'flex-end', justifyContent: 'space-between' }}>
              <span className="display-num" style={{ fontSize: '3.6rem' }}>
                <AnimatedNumber value={k.avg_price} decimals={2} />
                <span style={{ fontSize: '1.6rem', color: 'var(--orange)' }}>x</span>
              </span>
              <Sparkline data={state.sparklines.map((s) => s.avg_price)} color="#ff5500" height={34} />
            </div>
          </div>

          {/* Blaze Orange Bento Panel */}
          <div className="orange-hero-panel anim-enter anim-delay-1">
            <div className="orange-subtile">
              <span className="corner-dot" style={{ bottom: 12, right: 12, background: '#fff' }} />
              <span className="micro-label" style={{ opacity: 0.9 }}>
                Surging Zones
              </span>
              <span className="display-num" style={{ fontSize: '2.8rem' }}>
                <AnimatedNumber value={k.surge_zones} />
                <span style={{ fontSize: '1.3rem', opacity: 0.75 }}>/{k.total_zones}</span>
              </span>
            </div>

            <div className="orange-subtile">
              <span className="micro-label" style={{ opacity: 0.9 }}>
                Demand · 1H
              </span>
              <span className="display-num" style={{ fontSize: '2.8rem' }}>
                <AnimatedNumber value={k.total_requests} />
                <span style={{ fontSize: '1rem', marginLeft: 4, opacity: 0.85 }}>REQ</span>
              </span>
            </div>

            <div className="orange-subtile">
              <span className="micro-label" style={{ opacity: 0.9 }}>
                Free Drivers
              </span>
              <span className="display-num" style={{ fontSize: '2.8rem' }}>
                <AnimatedNumber value={k.free_drivers} />
                <span style={{ fontSize: '1rem', marginLeft: 4, opacity: 0.85 }}>ONLINE</span>
              </span>
            </div>

            <div className="orange-subtile">
              <span className="corner-dot" style={{ bottom: 12, right: 12, background: '#fff' }} />
              <span className="micro-label" style={{ opacity: 0.9 }}>
                Latency
              </span>
              <span className="display-num" style={{ fontSize: '2.8rem' }}>
                <AnimatedNumber value={k.latency_s} decimals={1} />
                <span style={{ fontSize: '1.2rem', marginLeft: 2, opacity: 0.85 }}>S</span>
              </span>
            </div>
          </div>
        </section>
      )}

      <div className="city-grid">
        <div style={{ display: 'flex', flexDirection: 'column', gap: 16 }}>
          <div style={{ position: 'relative' }}>
            <div className="map-overlay-top">
              <div className="map-pill-bar">
                <button
                  className={`map-pill-btn ${showCars ? 'active' : ''}`}
                  onClick={() => setShowCars((v) => !v)}
                >
                  Cars ({state.cars.length})
                </button>
                <button
                  className={`map-pill-btn ${showRequests ? 'active' : ''}`}
                  onClick={() => setShowRequests((v) => !v)}
                >
                  Requests
                </button>
                <button
                  className={`map-pill-btn ${showMoves ? 'active' : ''}`}
                  onClick={() => setShowMoves((v) => !v)}
                >
                  Moves ({state.rebalance_moves.length})
                </button>
                <button
                  className={`map-pill-btn ${showRoads ? 'active' : ''}`}
                  onClick={() => setShowRoads((v) => !v)}
                >
                  Roads
                </button>
              </div>
            </div>

            <CityMap
              zoneShapes={zoneShapes}
              zoneMetrics={state.zones}
              cars={state.cars}
              requests={state.requests}
              routes={routes}
              selectedZone={selectedZone}
              onSelectZone={setSelectedZone}
              onSelectCar={onSelectCar}
              showCars={showCars}
              showRequests={showRequests}
              showRoads={showRoads}
              height={500}
            />
          </div>

          <div className="card">
            <div className="card-header">
              <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
                <span className="display-title" style={{ fontSize: '1.25rem' }}>
                  {selectedZone}
                </span>
                {activeZone && (
                  <span className={`badge badge-${activeZone.status}`}>
                    {activeZone.multiplier.toFixed(1)}x · {activeZone.status}
                  </span>
                )}
              </div>
              {activeZone && (
                <span className="mono" style={{ fontSize: '0.78rem', color: 'var(--text-secondary)' }}>
                  {activeZone.requests} req / {activeZone.available_drivers} drv
                </span>
              )}
            </div>
            <div style={{ width: '100%', height: 155 }}>
              <ResponsiveContainer width="100%" height="100%">
                <AreaChart data={history} margin={{ top: 6, right: 8, bottom: 0, left: -24 }}>
                  <defs>
                    <linearGradient id="zoneMultGrad" x1="0" y1="0" x2="0" y2="1">
                      <stop offset="0%" stopColor="#ff5500" stopOpacity={0.28} />
                      <stop offset="100%" stopColor="#ff5500" stopOpacity={0} />
                    </linearGradient>
                  </defs>
                  <CartesianGrid stroke="rgba(20,24,31,0.06)" vertical={false} />
                  <XAxis dataKey="time" hide />
                  <YAxis domain={[1, 2.6]} tick={{ fill: '#8892a4', fontSize: 11 }} />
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
                    type="stepAfter"
                    dataKey="multiplier"
                    name="Shown"
                    stroke="#ff5500"
                    strokeWidth={2.4}
                    fill="url(#zoneMultGrad)"
                    isAnimationActive={false}
                  />
                  <Area
                    type="monotone"
                    dataKey="target"
                    name="Target"
                    stroke="#161a22"
                    strokeDasharray="4 4"
                    strokeWidth={1.4}
                    fill="none"
                    isAnimationActive={false}
                  />
                </AreaChart>
              </ResponsiveContainer>
            </div>
          </div>
        </div>

        <div style={{ display: 'flex', flexDirection: 'column', gap: 16 }}>
          <div className="card" style={{ padding: 0, overflow: 'hidden' }}>
            <div className="card-header" style={{ padding: '16px 18px 8px', marginBottom: 0 }}>
              <h3 className="card-title">Zone Matrix</h3>
              <span className="micro-label" style={{ color: 'var(--text-muted)' }}>
                10 Zones
              </span>
            </div>
            <div className="table-wrap">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Zone</th>
                    <th>Price</th>
                    <th>+1h</th>
                    <th>Req</th>
                    <th>Free</th>
                  </tr>
                </thead>
                <tbody>
                  {state.zones.map((z) => {
                    const color =
                      z.status === 'surge'
                        ? '#ff5500'
                        : z.status === 'busy'
                        ? '#f59e0b'
                        : '#161a22';
                    const pct = Math.min(100, ((z.multiplier - 1) / 1.5) * 100);
                    return (
                      <tr
                        key={z.zone}
                        className={selectedZone === z.zone ? 'selected' : ''}
                        onClick={() => setSelectedZone(z.zone)}
                      >
                        <td style={{ fontWeight: 600 }}>
                          {z.zone}
                          {z.rainy ? ' 🌧' : ''}
                          {z.event ? ' ★' : ''}
                        </td>
                        <td>
                          <div className="price-bar-wrap">
                            <span className="mono" style={{ color, fontWeight: 600, minWidth: 34 }}>
                              {z.multiplier.toFixed(1)}x
                            </span>
                            <div className="price-bar-track">
                              <div
                                className="price-bar-fill"
                                style={{ width: `${pct}%`, background: color }}
                              />
                            </div>
                          </div>
                        </td>
                        <td className="mono" style={{ color: 'var(--forecast)', fontWeight: 600 }}>
                          {z.forecast != null ? `${z.forecast.toFixed(1)}x` : '–'}
                        </td>
                        <td className="mono">{z.requests}</td>
                        <td className="mono" style={{ color: 'var(--text-secondary)' }}>
                          {z.available_drivers}
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          </div>

          {state.alerts.length > 0 && (
            <div className="card">
              <div className="card-header">
                <h3 className="card-title">Live Alerts</h3>
              </div>
              <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
                {state.alerts.slice(0, 4).map((a, i) => (
                  <div
                    key={i}
                    onClick={() => setSelectedZone(a.zone)}
                    style={{
                      display: 'flex',
                      alignItems: 'center',
                      justifyContent: 'space-between',
                      padding: '9px 12px',
                      borderRadius: 12,
                      background: 'var(--bg-subtle)',
                      cursor: 'pointer',
                    }}
                  >
                    <span style={{ fontSize: '0.82rem', fontWeight: 600 }}>{a.title}</span>
                    <span className={`badge badge-${a.severity}`}>{a.detail}</span>
                  </div>
                ))}
              </div>
            </div>
          )}
        </div>
      </div>
    </>
  );
}
