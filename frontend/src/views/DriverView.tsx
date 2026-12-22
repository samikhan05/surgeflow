import { useEffect, useMemo, useState } from 'react';
import { Navigation, Shuffle } from 'lucide-react';
import { api } from '../api';
import { CityMap, type RouteLine } from '../components/CityMap';
import type { CityState, DriverAdviceResponse, ZoneShape } from '../types';

interface DriverViewProps {
  state: CityState;
  zoneShapes: ZoneShape[];
  initialDriverId?: string;
}

export function DriverView({ state, zoneShapes, initialDriverId = '' }: DriverViewProps) {
  const [driverId, setDriverId] = useState<string>(initialDriverId);
  const [zoneOverride, setZoneOverride] = useState<string>('');
  const [advice, setAdvice] = useState<DriverAdviceResponse | null>(null);

  useEffect(() => {
    if (initialDriverId) {
      setZoneOverride('');
      setDriverId(initialDriverId);
    }
  }, [initialDriverId]);

  useEffect(() => {
    let active = true;
    api
      .driverAdvice({
        driver_id: zoneOverride ? undefined : driverId || undefined,
        zone: zoneOverride || undefined,
      })
      .then((res) => {
        if (!active) return;
        setAdvice(res);
        if (!driverId && res.driver_id) setDriverId(res.driver_id);
      })
      .catch(() => {});
    return () => {
      active = false;
    };
  }, [driverId, zoneOverride, state.timestamp_ms]);

  const routes: RouteLine[] = useMemo(() => {
    if (!advice) return [];
    const shapeMap = new Map(zoneShapes.map((z) => [z.name, z]));
    return advice.best_moves.slice(0, 2).map((m, idx) => {
      const dest = shapeMap.get(m.zone);
      return {
        from: [advice.lat, advice.lon],
        to: dest ? [dest.lat, dest.lon] : [advice.lat, advice.lon],
        color: idx === 0 ? '#ff5500' : '#161a22',
        dashed: idx > 0,
        label: `${m.zone} · +PKR ${m.gain_pkr} (${m.eta_min}m)`,
      };
    });
  }, [advice, zoneShapes]);

  const freeCars = state.cars.filter((c) => c.status === 'available');

  return (
    <div className="split-2">
      <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
        <div className="card" style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
          <div className="card-header" style={{ marginBottom: 0 }}>
            <h3 className="card-title">Driver Target</h3>
            {freeCars.length > 0 && (
              <button
                className="btn"
                onClick={() => {
                  setZoneOverride('');
                  const pick = freeCars[Math.floor(Math.random() * freeCars.length)];
                  if (pick) setDriverId(pick.driver_id);
                }}
              >
                <Shuffle size={13} /> Random Free
              </button>
            )}
          </div>

          <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 8 }}>
            <select
              className="input"
              value={zoneOverride ? '' : driverId}
              onChange={(e) => {
                setZoneOverride('');
                setDriverId(e.target.value);
              }}
            >
              <option value="">Auto Driver</option>
              {state.cars.slice(0, 60).map((c) => (
                <option key={c.driver_id} value={c.driver_id}>
                  {c.driver_id} · {c.zone}
                </option>
              ))}
            </select>

            <select
              className="input"
              value={zoneOverride}
              onChange={(e) => setZoneOverride(e.target.value)}
            >
              <option value="">Or pick zone…</option>
              {zoneShapes.map((z) => (
                <option key={z.name} value={z.name}>
                  {z.name}
                </option>
              ))}
            </select>
          </div>

          {advice && !advice.error && (
            <div
              style={{
                display: 'flex',
                flexDirection: 'column',
                gap: 6,
                paddingTop: 8,
                borderTop: '1px solid var(--border-subtle)',
                fontSize: '0.84rem',
              }}
            >
              <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
                <span>
                  In <strong>{advice.here}</strong>
                </span>
                <span className="mono" style={{ color: 'var(--text-secondary)' }}>
                  {advice.stay.price_now.toFixed(1)}x · {advice.stay.riders_per_driver} req/drv
                </span>
              </div>
              {advice.note && (
                <span className="badge badge-busy" style={{ alignSelf: 'flex-start' }}>
                  {advice.note}
                </span>
              )}
            </div>
          )}
        </div>

        {advice && !advice.error && advice.best_moves.length === 0 && (
          <div className="carbon-card">
            <span className="corner-dot" style={{ top: 18, right: 18, background: 'var(--normal)' }} />
            <span className="micro-label" style={{ color: 'var(--normal)' }}>
              Best Move
            </span>
            <span className="display-title" style={{ fontSize: '2rem' }}>
              Stay in {advice.here}
            </span>
          </div>
        )}

        {advice &&
          !advice.error &&
          advice.best_moves.slice(0, 2).map((m, idx) => (
            <div
              key={m.zone}
              className={idx === 0 ? 'carbon-card' : 'card'}
              style={idx === 0 ? { padding: '18px 20px' } : undefined}
            >
              {idx === 0 && (
                <span className="corner-dot" style={{ top: 18, right: 18, background: 'var(--orange)' }} />
              )}
              <div className="card-header" style={{ marginBottom: 4 }}>
                <span
                  className="micro-label"
                  style={{ color: idx === 0 ? 'var(--orange)' : 'var(--text-secondary)' }}
                >
                  <Navigation size={11} style={{ marginRight: 4, verticalAlign: '-1px' }} />
                  {idx === 0 ? 'Best Move' : 'Alternative'}
                </span>
                <span className="mono" style={{ fontSize: '0.78rem', opacity: 0.75 }}>
                  {m.km} km · {m.eta_min} min
                </span>
              </div>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'baseline' }}>
                <span className="display-title" style={{ fontSize: '1.6rem' }}>
                  {advice.here} → {m.zone}
                </span>
                <span
                  className="display-num"
                  style={{
                    fontSize: '2.2rem',
                    color: idx === 0 ? 'var(--orange)' : 'var(--text-primary)',
                  }}
                >
                  +{m.gain_pkr}
                  <span style={{ fontSize: '0.9rem', marginLeft: 3 }}>PKR</span>
                </span>
              </div>
              <div
                style={{
                  display: 'flex',
                  justifyContent: 'space-between',
                  marginTop: 8,
                  paddingTop: 8,
                  borderTop: idx === 0 ? '1px solid rgba(255,255,255,0.1)' : '1px solid var(--border-subtle)',
                  fontSize: '0.78rem',
                  opacity: 0.8,
                }}
              >
                <span>
                  Arrival: <strong className="mono">{m.price_arrival.toFixed(1)}x</strong>
                </span>
                <span>
                  Est. fare: <strong className="mono">PKR {m.trip_fare_pkr.toLocaleString()}</strong>
                </span>
              </div>
            </div>
          ))}

        {advice && !advice.error && advice.all_options.length > 0 && (
          <div className="card" style={{ padding: '12px 16px' }}>
            <details className="clean-details" style={{ borderTop: 'none', paddingTop: 0, marginTop: 0 }}>
              <summary>
                <span>All Reachable Zones ({advice.all_options.filter((o) => o.reachable).length})</span>
                <span className="mono" style={{ fontSize: '0.72rem', opacity: 0.7 }}>
                  ≤ {advice.max_eta_min}m
                </span>
              </summary>
              <div className="table-wrap" style={{ marginTop: 10 }}>
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Zone</th>
                      <th>ETA</th>
                      <th>Arrival</th>
                      <th>Gain</th>
                    </tr>
                  </thead>
                  <tbody>
                    {advice.all_options
                      .filter((o) => o.reachable)
                      .map((o) => (
                        <tr key={o.zone}>
                          <td style={{ fontWeight: 600 }}>{o.zone}</td>
                          <td className="mono">{o.eta_min}m</td>
                          <td className="mono">{o.price_arrival.toFixed(1)}x</td>
                          <td
                            className="mono"
                            style={{
                              fontWeight: 600,
                              color: o.gain_pkr > 0 ? 'var(--normal)' : 'var(--text-muted)',
                            }}
                          >
                            {o.gain_pkr >= 0 ? '+' : ''}
                            {o.gain_pkr}
                          </td>
                        </tr>
                      ))}
                  </tbody>
                </table>
              </div>
            </details>
          </div>
        )}
      </div>

      <CityMap
        zoneShapes={zoneShapes}
        zoneMetrics={state.zones}
        cars={state.cars}
        routes={routes}
        highlightPoint={advice ? [advice.lat, advice.lon] : null}
        selectedZone={advice?.here}
        height={560}
      />
    </div>
  );
}
