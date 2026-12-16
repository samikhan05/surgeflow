import { Suspense, lazy, useEffect, useState } from 'react';
import {
  Activity,
  Car,
  CloudRain,
  Map as MapIcon,
  SlidersHorizontal,
  Sparkles,
  User,
} from 'lucide-react';
import { api } from './api';
import { ControlsDrawer } from './components/ControlsDrawer';
import { LoadingSkeleton } from './components/LoadingSkeleton';
import { SurgeFlowLogo } from './components/SurgeFlowLogo';
import type { CityState, ControlState, ZoneShape } from './types';

const CityView = lazy(() => import('./views/CityView').then((m) => ({ default: m.CityView })));
const DriverView = lazy(() => import('./views/DriverView').then((m) => ({ default: m.DriverView })));
const RiderView = lazy(() => import('./views/RiderView').then((m) => ({ default: m.RiderView })));
const ForecastView = lazy(() =>
  import('./views/ForecastView').then((m) => ({ default: m.ForecastView }))
);
const SystemView = lazy(() => import('./views/SystemView').then((m) => ({ default: m.SystemView })));

type Tab = 'city' | 'driver' | 'rider' | 'forecast' | 'system';

const TABS: { id: Tab; label: string; icon: typeof MapIcon }[] = [
  { id: 'city', label: 'City', icon: MapIcon },
  { id: 'driver', label: 'Driver', icon: Car },
  { id: 'rider', label: 'Rider', icon: User },
  { id: 'forecast', label: 'Forecast', icon: Sparkles },
  { id: 'system', label: 'System', icon: Activity },
];

function tabFromPath(pathname: string): Tab {
  const seg = pathname.replace(/^\/+|\/+$/g, '').toLowerCase() as Tab;
  return TABS.some((t) => t.id === seg) ? seg : 'city';
}

function driverFromSearch(search: string): string {
  return new URLSearchParams(search).get('driver') ?? '';
}

export function App() {
  const [tab, setTab] = useState<Tab>(() => tabFromPath(window.location.pathname));
  const [selectedDriverId, setSelectedDriverId] = useState<string>(() =>
    driverFromSearch(window.location.search)
  );
  const [zoneShapes, setZoneShapes] = useState<ZoneShape[]>([]);
  const [state, setState] = useState<CityState | null>(null);
  const [controlsOpen, setControlsOpen] = useState(false);

  const navigate = (next: Tab, driverId?: string) => {
    setTab(next);
    if (driverId !== undefined) setSelectedDriverId(driverId);
    const query = next === 'driver' && driverId ? `?driver=${encodeURIComponent(driverId)}` : '';
    const target = `/${next}${query}`;
    if (window.location.pathname + window.location.search !== target) {
      window.history.pushState({ tab: next, driverId }, '', target);
    }
  };

  useEffect(() => {
    if (window.location.pathname === '/' || tabFromPath(window.location.pathname) !== tab) {
      window.history.replaceState({ tab }, '', `/${tab}${window.location.search}`);
    }
    const onPop = () => {
      setTab(tabFromPath(window.location.pathname));
      setSelectedDriverId(driverFromSearch(window.location.search));
    };
    window.addEventListener('popstate', onPop);
    return () => window.removeEventListener('popstate', onPop);
  }, []);

  useEffect(() => {
    api.zones().then((res) => setZoneShapes(res.zones)).catch(() => {});
  }, []);

  useEffect(() => {
    let active = true;
    let pollId: number | null = null;

    const startPolling = () => {
      if (pollId !== null) return;
      const poll = () => {
        api
          .state()
          .then((res) => {
            if (active) setState(res);
          })
          .catch(() => {});
      };
      poll();
      pollId = window.setInterval(poll, 1800);
    };

    let es: EventSource | null = null;
    try {
      es = new EventSource('/api/stream');
      es.onmessage = (ev) => {
        if (!active) return;
        try {
          setState(JSON.parse(ev.data));
        } catch {
          // ignore malformed event
        }
      };
      es.onerror = () => {
        es?.close();
        es = null;
        startPolling();
      };
    } catch {
      startPolling();
    }

    return () => {
      active = false;
      es?.close();
      if (pollId !== null) window.clearInterval(pollId);
    };
  }, []);

  const simHour = (state?.sim_status as { sim_hour?: number } | null)?.sim_hour;
  const clock =
    typeof simHour === 'number'
      ? `${String(Math.floor(simHour) % 24).padStart(2, '0')}:${String(
          Math.floor((simHour % 1) * 60)
        ).padStart(2, '0')}`
      : '--:--';
  const live = Boolean(state?.kafka_connected);
  const rainy = (state?.rain_zones?.length ?? 0) > 0;

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand">
          <div className="brand-mark" style={{ background: 'transparent', boxShadow: 'none' }}>
            <SurgeFlowLogo size={38} />
          </div>
          <div className="brand-text">
            <span className="brand-name">SurgeFlow</span>
            <span className="brand-sub">Islamabad · Live</span>
          </div>
        </div>

        <nav className="nav-pills" aria-label="Primary Navigation">
          {TABS.map(({ id, label, icon: Icon }) => (
            <button
              key={id}
              className={`nav-pill ${tab === id ? 'active' : ''}`}
              onClick={() => navigate(id)}
            >
              <Icon size={14} />
              <span>{label}</span>
            </button>
          ))}
        </nav>

        <div className="topbar-meta">
          {rainy && (
            <span className="pill-outline" style={{ borderColor: '#38bdf8', color: '#0284c7' }}>
              <CloudRain size={13} />
              <span>Rain</span>
            </span>
          )}
          <span className="pill-outline mono">
            <span className={`dot ${live ? 'live' : 'offline'}`} />
            <span>{clock}</span>
          </span>
          <button className="btn" onClick={() => setControlsOpen(true)}>
            <SlidersHorizontal size={14} />
            <span>Controls</span>
          </button>
        </div>
      </header>

      <main className="main-content">
        {!state ? (
          <LoadingSkeleton />
        ) : (
          <Suspense fallback={<LoadingSkeleton />}>
            <div key={tab} className="anim-enter" style={{ display: 'flex', flexDirection: 'column', gap: 18 }}>
              {tab === 'city' && (
                <CityView
                  state={state}
                  zoneShapes={zoneShapes}
                  onSelectCar={(id) => navigate('driver', id)}
                />
              )}
              {tab === 'driver' && (
                <DriverView
                  state={state}
                  zoneShapes={zoneShapes}
                  initialDriverId={selectedDriverId}
                />
              )}
              {tab === 'rider' && <RiderView state={state} zoneShapes={zoneShapes} />}
              {tab === 'forecast' && <ForecastView state={state} />}
              {tab === 'system' && <SystemView state={state} />}
            </div>
          </Suspense>
        )}
      </main>

      {state && (
        <ControlsDrawer
          open={controlsOpen}
          onClose={() => setControlsOpen(false)}
          control={state.control}
          zones={zoneShapes}
          onUpdated={(ctrl: ControlState) =>
            setState((prev) => (prev ? { ...prev, control: ctrl } : prev))
          }
        />
      )}
    </div>
  );
}

export default App;
