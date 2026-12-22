import { useEffect, useMemo, useState } from 'react';
import { ArrowLeftRight } from 'lucide-react';
import { Bar, BarChart, Cell, ResponsiveContainer, Tooltip, XAxis } from 'recharts';
import { api } from '../api';
import { CityMap, type MapPin, type RouteLine } from '../components/CityMap';
import type { CityState, RiderQuoteResponse, ZoneShape } from '../types';

interface RiderViewProps {
  state: CityState;
  zoneShapes: ZoneShape[];
}

export function RiderView({ state, zoneShapes }: RiderViewProps) {
  const [pickup, setPickup] = useState('Blue Area');
  const [dropoff, setDropoff] = useState('F-6');
  const [quote, setQuote] = useState<RiderQuoteResponse | null>(null);

  useEffect(() => {
    let active = true;
    api
      .riderQuote(pickup, dropoff)
      .then((res) => {
        if (active) setQuote(res);
      })
      .catch(() => {});
    return () => {
      active = false;
    };
  }, [pickup, dropoff, state.timestamp_ms]);

  const routes: RouteLine[] = useMemo(() => {
    const a = zoneShapes.find((z) => z.name === pickup);
    const b = zoneShapes.find((z) => z.name === dropoff);
    if (!a || !b) return [];
    const list: RouteLine[] = [
      {
        from: [a.lat, a.lon],
        to: [b.lat, b.lon],
        color: '#ff5500',
        label: `${pickup} → ${dropoff}`,
      },
    ];
    if (quote?.nearest_car) {
      list.push({
        from: [quote.nearest_car.lat, quote.nearest_car.lon],
        to: [a.lat, a.lon],
        color: '#161a22',
        dashed: true,
        label: `Nearest driver (${quote.nearest_km} km)`,
      });
    }
    return list;
  }, [pickup, dropoff, quote, zoneShapes]);

  const { pins, fitPoints } = useMemo(() => {
    const a = zoneShapes.find((z) => z.name === pickup);
    const b = zoneShapes.find((z) => z.name === dropoff);
    if (!a || !b) return { pins: [] as MapPin[], fitPoints: null };
    return {
      pins: [
        { pos: [a.lat, a.lon], color: '#10b981', label: `Pickup: ${pickup}` },
        { pos: [b.lat, b.lon], color: '#ff3b30', label: `Drop-off: ${dropoff}` },
      ] as MapPin[],
      // zoom to the trip only (not the driver line), so the map does not jump every few seconds
      fitPoints: [[a.lat, a.lon], [b.lat, b.lon]] as [number, number][],
    };
  }, [pickup, dropoff, zoneShapes]);

  return (
    <div className="split-2">
      <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
        <div className="card" style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
          <h3 className="card-title">Route</h3>
          <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
            <select
              className="input"
              value={pickup}
              onChange={(e) => setPickup(e.target.value)}
            >
              {zoneShapes.map((z) => (
                <option key={z.name} value={z.name}>
                  From: {z.name}
                </option>
              ))}
            </select>
            <button
              className="btn"
              onClick={() => {
                setPickup(dropoff);
                setDropoff(pickup);
              }}
              aria-label="Swap pickup and dropoff"
            >
              <ArrowLeftRight size={14} />
            </button>
            <select
              className="input"
              value={dropoff}
              onChange={(e) => setDropoff(e.target.value)}
            >
              {zoneShapes.map((z) => (
                <option key={z.name} value={z.name}>
                  To: {z.name}
                </option>
              ))}
            </select>
          </div>
        </div>

        {quote && !quote.error && (
          <>
            <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 12 }}>
              <div className="carbon-card" style={{ padding: '16px 18px' }}>
                <span className="corner-dot" style={{ top: 14, right: 14, background: 'var(--orange)' }} />
                <span className="micro-label" style={{ color: 'var(--orange)' }}>
                  Fare Estimate
                </span>
                <span className="display-num" style={{ fontSize: '2.5rem' }}>
                  {quote.fare_pkr.toLocaleString()}
                  <span style={{ fontSize: '0.9rem', marginLeft: 4, opacity: 0.75 }}>PKR</span>
                </span>
                <span className="mono" style={{ fontSize: '0.72rem', color: '#94a3b8' }}>
                  {quote.surge_extra_pkr > 0 ? `+PKR ${quote.surge_extra_pkr} surge` : 'Base fare'}
                </span>
              </div>

              <div
                className="orange-subtile"
                style={{
                  background: 'var(--orange-grad)',
                  color: '#fff',
                  border: 'none',
                  padding: '16px 18px',
                }}
              >
                <span className="corner-dot" style={{ top: 14, right: 14, background: '#fff' }} />
                <span className="micro-label" style={{ opacity: 0.9 }}>
                  Driver ETA
                </span>
                <span className="display-num" style={{ fontSize: '2.5rem' }}>
                  {quote.eta_min != null ? quote.eta_min : '–'}
                  <span style={{ fontSize: '1rem', marginLeft: 3 }}>MIN</span>
                </span>
                <span className="mono" style={{ fontSize: '0.72rem', opacity: 0.9 }}>
                  {quote.km} km · {quote.trip_min}m trip
                </span>
              </div>
            </div>

            <div className="card">
              <div className="card-header">
                <h3 className="card-title">Book Now vs Wait</h3>
                <span className={`badge badge-${quote.status}`}>{quote.multiplier.toFixed(1)}x</span>
              </div>
              <p style={{ margin: '0 0 12px', fontSize: '0.84rem', color: 'var(--text-secondary)', fontWeight: 500 }}>
                {quote.tip}
              </p>
              <div style={{ width: '100%', height: 150 }}>
                <ResponsiveContainer width="100%" height="100%">
                  <BarChart data={quote.forecast_steps} margin={{ top: 6, right: 6, bottom: 0, left: 6 }}>
                    <XAxis dataKey="label" tick={{ fill: '#525b6c', fontSize: 11 }} axisLine={false} tickLine={false} />
                    <Tooltip
                      contentStyle={{
                        background: '#161a22',
                        color: '#fff',
                        border: 'none',
                        borderRadius: 10,
                        fontSize: 12,
                      }}
                      formatter={(val: any) => [`PKR ${Number(val).toLocaleString()}`, 'Fare']}
                    />
                    <Bar dataKey="fare_pkr" radius={[8, 8, 0, 0]} isAnimationActive={false}>
                      {quote.forecast_steps.map((_, i) => (
                        <Cell key={i} fill={i === 0 ? '#ff5500' : '#161a22'} />
                      ))}
                    </Bar>
                  </BarChart>
                </ResponsiveContainer>
              </div>

              <details className="clean-details">
                <summary>
                  <span>Fare Breakdown</span>
                  <span className="mono" style={{ color: 'var(--orange)' }}>
                    {quote.accept_pct}% accept rate
                  </span>
                </summary>
                <div
                  style={{
                    display: 'grid',
                    gridTemplateColumns: '1fr auto',
                    gap: '6px 12px',
                    marginTop: 10,
                    fontSize: '0.8rem',
                  }}
                >
                  <span style={{ color: 'var(--text-secondary)' }}>Base fare</span>
                  <span className="mono">PKR {quote.base_pkr}</span>
                  <span style={{ color: 'var(--text-secondary)' }}>
                    Distance ({quote.km} km × {quote.per_km_pkr})
                  </span>
                  <span className="mono">PKR {Math.round(quote.km * quote.per_km_pkr)}</span>
                  <span style={{ color: 'var(--text-secondary)' }}>Normal fare</span>
                  <span className="mono">PKR {quote.normal_fare_pkr.toLocaleString()}</span>
                  <span style={{ fontWeight: 600 }}>Surge ({quote.multiplier.toFixed(1)}x)</span>
                  <span className="mono" style={{ fontWeight: 700, color: 'var(--orange)' }}>
                    PKR {quote.fare_pkr.toLocaleString()}
                  </span>
                </div>
              </details>
            </div>
          </>
        )}
      </div>

      <CityMap
        zoneShapes={zoneShapes}
        zoneMetrics={state.zones}
        cars={quote?.nearest_car ? [quote.nearest_car] : []}
        routes={routes}
        pins={pins}
        fitPoints={fitPoints}
        selectedZone={pickup}
        height={560}
      />
    </div>
  );
}
