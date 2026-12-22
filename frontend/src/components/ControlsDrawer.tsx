import { RotateCcw, X } from 'lucide-react';
import { api } from '../api';
import type { ControlState, ZoneShape } from '../types';

interface ControlsDrawerProps {
  open: boolean;
  onClose: () => void;
  control: ControlState;
  zones: ZoneShape[];
  onUpdated: (ctrl: ControlState) => void;
}

export function ControlsDrawer({
  open,
  onClose,
  control,
  zones,
  onUpdated,
}: ControlsDrawerProps) {
  if (!open) return null;

  const update = async (patch: Partial<ControlState>) => {
    const res = await api.updateControl(patch);
    onUpdated(res.control);
  };

  const toggleRainZone = (z: string) => {
    const set = new Set(control.rain_zones);
    if (set.has(z)) set.delete(z);
    else set.add(z);
    update({ rain_zones: Array.from(set) });
  };

  const weatherMode =
    control.weather === 'clear'
      ? 'clear'
      : control.rain_intensity === 'light'
      ? 'light'
      : 'heavy';

  return (
    <div className="drawer-backdrop" onClick={onClose}>
      <aside
        className="drawer-panel"
        onClick={(e) => e.stopPropagation()}
        aria-label="Simulator Controls"
      >
        <div className="card-header" style={{ marginBottom: 0 }}>
          <h2 style={{ fontSize: '1rem', fontWeight: 600, margin: 0 }}>City Controls</h2>
          <button className="btn" onClick={onClose} aria-label="Close">
            <X size={15} />
          </button>
        </div>

        <div className="field-group">
          <span className="field-label">Weather</span>
          <div className="segmented">
            <button
              className={`seg-btn ${weatherMode === 'clear' ? 'active' : ''}`}
              onClick={() => update({ weather: 'clear' })}
            >
              Clear
            </button>
            <button
              className={`seg-btn ${weatherMode === 'light' ? 'active' : ''}`}
              onClick={() => update({ weather: 'rain', rain_intensity: 'light' })}
            >
              Light Rain
            </button>
            <button
              className={`seg-btn ${weatherMode === 'heavy' ? 'active' : ''}`}
              onClick={() => update({ weather: 'rain', rain_intensity: 'heavy' })}
            >
              Heavy Rain
            </button>
          </div>
        </div>

        {control.weather === 'rain' && (
          <div className="field-group">
            <span className="field-label">
              Rain Zones {control.rain_zones.length === 0 ? '(All City)' : ''}
            </span>
            <div className="chip-grid">
              {zones.map((z) => {
                const active = control.rain_zones.includes(z.name);
                return (
                  <button
                    key={z.name}
                    className={`chip ${active ? 'active' : ''}`}
                    onClick={() => toggleRainZone(z.name)}
                  >
                    {z.name}
                  </button>
                );
              })}
            </div>
          </div>
        )}

        <div className="field-group">
          <span className="field-label">Special Event (4x Demand)</span>
          <select
            className="input"
            value={control.event_zone ?? ''}
            onChange={(e) => update({ event_zone: e.target.value || null })}
          >
            <option value="">None</option>
            {zones.map((z) => (
              <option key={z.name} value={z.name}>
                {z.name}
              </option>
            ))}
          </select>
        </div>

        <div className="field-group">
          <div style={{ display: 'flex', justifyContent: 'space-between' }}>
            <span className="field-label">City Clock</span>
            <span className="mono" style={{ fontSize: '0.78rem' }}>
              {control.fixed_hour == null
                ? 'Live'
                : `${String(Math.floor(control.fixed_hour)).padStart(2, '0')}:${String(
                    Math.round((control.fixed_hour % 1) * 60)
                  ).padStart(2, '0')}`}
            </span>
          </div>
          <div className="segmented" style={{ gridTemplateColumns: 'repeat(4, 1fr)' }}>
            <button
              className={`seg-btn ${control.fixed_hour == null ? 'active' : ''}`}
              onClick={() => update({ fixed_hour: null })}
            >
              Live
            </button>
            <button
              className={`seg-btn ${control.fixed_hour === 8.5 ? 'active' : ''}`}
              onClick={() => update({ fixed_hour: 8.5 })}
            >
              AM
            </button>
            <button
              className={`seg-btn ${control.fixed_hour === 17.5 ? 'active' : ''}`}
              onClick={() => update({ fixed_hour: 17.5 })}
            >
              PM
            </button>
            <button
              className={`seg-btn ${control.fixed_hour === 2.0 ? 'active' : ''}`}
              onClick={() => update({ fixed_hour: 2.0 })}
            >
              Night
            </button>
          </div>
          <input
            type="range"
            min={0}
            max={23.5}
            step={0.5}
            value={control.fixed_hour ?? 12}
            onChange={(e) => update({ fixed_hour: parseFloat(e.target.value) })}
          />
        </div>

        <div className="field-group">
          <div style={{ display: 'flex', justifyContent: 'space-between' }}>
            <span className="field-label">Demand Scale</span>
            <span className="mono" style={{ fontSize: '0.8rem' }}>
              {control.rate_scale.toFixed(1)}x
            </span>
          </div>
          <input
            type="range"
            min={0.5}
            max={5}
            step={0.5}
            value={control.rate_scale}
            onChange={(e) => update({ rate_scale: parseFloat(e.target.value) })}
          />
        </div>

        <div className="field-group">
          <div style={{ display: 'flex', justifyContent: 'space-between' }}>
            <span className="field-label">Late Events</span>
            <span className="mono" style={{ fontSize: '0.8rem' }}>
              {control.late_pct}%
            </span>
          </div>
          <input
            type="range"
            min={0}
            max={30}
            step={5}
            value={control.late_pct}
            onChange={(e) => update({ late_pct: parseInt(e.target.value, 10) })}
          />
        </div>

        <div className="field-group">
          <div style={{ display: 'flex', justifyContent: 'space-between' }}>
            <span className="field-label">Duplicate Events</span>
            <span className="mono" style={{ fontSize: '0.8rem' }}>
              {control.dup_pct}%
            </span>
          </div>
          <input
            type="range"
            min={0}
            max={30}
            step={5}
            value={control.dup_pct}
            onChange={(e) => update({ dup_pct: parseInt(e.target.value, 10) })}
          />
        </div>

        <button
          className="btn"
          style={{ marginTop: 'auto', justifyContent: 'center' }}
          onClick={() =>
            update({
              weather: 'clear',
              rain_zones: [],
              rain_intensity: 'heavy',
              event_zone: null,
              fixed_hour: null,
              rate_scale: 1.0,
              late_pct: 0,
              dup_pct: 0,
            })
          }
        >
          <RotateCcw size={14} /> Reset Defaults
        </button>
      </aside>
    </div>
  );
}
