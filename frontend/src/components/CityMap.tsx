import { useEffect, useMemo, useRef } from 'react';
import L from 'leaflet';
import {
  CircleMarker,
  MapContainer,
  Marker,
  Polygon,
  Polyline,
  TileLayer,
  Tooltip,
  useMap,
} from 'react-leaflet';
import type { CarPosition, RideRequestDot, ZoneMetric, ZoneShape } from '../types';
import {
  ROAD_SEGMENTS,
  bearingDeg,
  findRoadPath,
  interpolateAlongPath,
  type LatLon,
} from '../utils/roadNetwork';

export interface MapPin {
  pos: [number, number];
  color: string;
  label: string;
}

export interface RouteLine {
  from: [number, number];
  to: [number, number];
  color: string;
  dashed?: boolean;
  label?: string;
}

interface CityMapProps {
  zoneShapes: ZoneShape[];
  zoneMetrics: ZoneMetric[];
  cars?: CarPosition[];
  requests?: RideRequestDot[];
  routes?: RouteLine[];
  selectedZone?: string | null;
  onSelectZone?: (zone: string) => void;
  onSelectCar?: (driverId: string) => void;
  showCars?: boolean;
  showRequests?: boolean;
  showRoads?: boolean;
  showZoneLabels?: boolean;
  height?: number;
  highlightPoint?: [number, number] | null;
  pins?: MapPin[];
  /** zoom the map so all these points are visible (re-zooms only when the points change) */
  fitPoints?: [number, number][] | null;
}

// Free Esri street tiles: no API key, and allowed for apps (tile.openstreetmap.org is not meant for app traffic)
const TILE_URL = 'https://server.arcgisonline.com/ArcGIS/rest/services/World_Street_Map/MapServer/tile/{z}/{y}/{x}';
const TILE_ATTRIBUTION = 'Tiles &copy; Esri &mdash; Esri, HERE, Garmin, &copy; OpenStreetMap contributors';

function FitView({ points }: { points: [number, number][] }) {
  const map = useMap();
  const key = JSON.stringify(points);
  useEffect(() => {
    if (points.length >= 2) {
      map.fitBounds(L.latLngBounds(points), { padding: [60, 60], maxZoom: 14 });
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key, map]);
  return null;
}

function priceColor(multiplier: number): string {
  if (multiplier >= 1.8) return '#ff5500';
  if (multiplier >= 1.2) return '#f59e0b';
  return '#161a22';
}

function carColor(status: CarPosition['status']): string {
  if (status === 'available') return '#10b981';
  if (status === 'repositioning') return '#ff5500';
  return '#2563eb';
}

function createCarIcon(status: CarPosition['status'], initialBearing: number): L.DivIcon {
  const body = carColor(status);
  const lights = status !== 'available';
  const html = `
    <div class="car-svg-wrap" style="transform: rotate(${initialBearing}deg)">
      <svg width="20" height="20" viewBox="0 0 24 24" fill="none" xmlns="http://www.w3.org/2000/svg">
        ${
          lights
            ? `<path d="M8.5 3L6.5 0.5H10.5L9.5 3Z" fill="#FEF08A" opacity="0.65"/>
               <path d="M15.5 3L13.5 0.5H17.5L16.5 3Z" fill="#FEF08A" opacity="0.65"/>`
            : ''
        }
        <rect x="6.5" y="3" width="11" height="18" rx="3.8" fill="${body}" stroke="#FFFFFF" stroke-width="1.4"/>
        <rect x="8.2" y="6.2" width="7.6" height="4.2" rx="1.4" fill="#0F172A" opacity="0.85"/>
        <rect x="8.5" y="11.2" width="7" height="5" rx="1.2" fill="#FFFFFF" opacity="0.28"/>
        <rect x="8.4" y="16.8" width="7.2" height="2.2" rx="0.9" fill="#0F172A" opacity="0.7"/>
        <circle cx="8.3" cy="20.2" r="0.9" fill="#FCA5A5"/>
        <circle cx="15.7" cy="20.2" r="0.9" fill="#FCA5A5"/>
      </svg>
    </div>
  `;
  return L.divIcon({
    className: 'car-marker-icon',
    html,
    iconSize: [24, 24],
    iconAnchor: [12, 12],
  });
}

function AnimatedCarMarker({
  car,
  onSelectCar,
}: {
  car: CarPosition;
  onSelectCar?: (driverId: string) => void;
}) {
  const markerRef = useRef<L.Marker | null>(null);

  const roadPath = useMemo<LatLon[] | null>(() => {
    if (
      car.status === 'available' ||
      car.from_lat == null ||
      car.from_lon == null ||
      car.to_lat == null ||
      car.to_lon == null ||
      !car.leg_end_ms ||
      !car.leg_start_ms ||
      car.leg_end_ms <= car.leg_start_ms
    ) {
      return null;
    }
    return findRoadPath([car.from_lat, car.from_lon], [car.to_lat, car.to_lon]);
  }, [
    car.status,
    car.from_lat,
    car.from_lon,
    car.to_lat,
    car.to_lon,
    car.leg_start_ms,
    car.leg_end_ms,
  ]);

  const initialBearing = useMemo(() => {
    if (roadPath && roadPath.length >= 2) {
      return bearingDeg(roadPath[0], roadPath[1]);
    }
    // Deterministic subtle parked angle per driver_id
    let hash = 0;
    for (let i = 0; i < car.driver_id.length; i++) {
      hash = (hash * 31 + car.driver_id.charCodeAt(i)) % 360;
    }
    return hash;
  }, [roadPath, car.driver_id]);

  const icon = useMemo(
    () => createCarIcon(car.status, initialBearing),
    [car.status, initialBearing]
  );

  useEffect(() => {
    if (!roadPath || !car.leg_start_ms || !car.leg_end_ms) {
      markerRef.current?.setLatLng([car.lat, car.lon]);
      return;
    }

    let rafId = 0;
    const startMs = car.leg_start_ms;
    const endMs = car.leg_end_ms;

    const tick = () => {
      const now = Date.now();
      const progress = Math.min(1, Math.max(0, (now - startMs) / (endMs - startMs)));
      const { pos, bearing } = interpolateAlongPath(roadPath, progress);
      const m = markerRef.current;
      if (m) {
        m.setLatLng(pos);
        const el = m.getElement()?.querySelector('.car-svg-wrap') as HTMLElement | null;
        if (el) {
          el.style.transform = `rotate(${bearing}deg)`;
        }
      }
      if (progress < 1) {
        rafId = requestAnimationFrame(tick);
      }
    };

    rafId = requestAnimationFrame(tick);
    return () => cancelAnimationFrame(rafId);
  }, [roadPath, car.lat, car.lon, car.leg_start_ms, car.leg_end_ms]);

  return (
    <Marker
      ref={markerRef}
      position={[car.lat, car.lon]}
      icon={icon}
      eventHandlers={
        onSelectCar
          ? {
              click: () => onSelectCar(car.driver_id),
            }
          : undefined
      }
    >
      <Tooltip className="zone-tooltip">
        <span>
          {car.driver_id} · {car.status.replace('_', ' ')}
          {car.dest_zone ? ` → ${car.dest_zone}` : ''}
        </span>
      </Tooltip>
    </Marker>
  );
}

export function CityMap({
  zoneShapes,
  zoneMetrics,
  cars = [],
  requests = [],
  routes = [],
  selectedZone,
  onSelectZone,
  onSelectCar,
  showCars = true,
  showRequests = false,
  showRoads = true,
  showZoneLabels = true,
  height = 520,
  highlightPoint = null,
  pins = [],
  fitPoints = null,
}: CityMapProps) {
  const metricMap = useMemo(() => {
    const m = new Map<string, ZoneMetric>();
    for (const z of zoneMetrics) m.set(z.zone, z);
    return m;
  }, [zoneMetrics]);

  const roadRoutes = useMemo(
    () =>
      routes.map((rt) => ({
        ...rt,
        path: findRoadPath(rt.from, rt.to),
      })),
    [routes]
  );

  return (
    <div className="map-shell" style={{ height }}>
      <MapContainer
        center={[33.65, 73.065]}
        zoom={12}
        zoomControl={false}
        style={{ width: '100%', height: '100%' }}
      >
        <TileLayer url={TILE_URL} attribution={TILE_ATTRIBUTION} maxZoom={19} />
        {fitPoints && <FitView points={fitPoints} />}

        {/* Zone Voronoi Polygons (under roads so asphalt roads sit cleanly on top) */}
        {zoneShapes.map((shape) => {
          const z = metricMap.get(shape.name);
          const mult = z?.multiplier ?? 1.0;
          const color = priceColor(mult);
          const isSelected = selectedZone === shape.name;

          return (
            <Polygon
              key={shape.name}
              positions={shape.polygon}
              pathOptions={{
                color: isSelected ? '#ff5500' : color,
                weight: isSelected ? 2.8 : 1.3,
                opacity: isSelected ? 0.95 : 0.42,
                fillColor: color,
                fillOpacity: isSelected ? 0.16 : mult >= 1.8 ? 0.16 : mult >= 1.2 ? 0.1 : 0.03,
              }}
              eventHandlers={{
                click: () => onSelectZone?.(shape.name),
              }}
            >
              <Tooltip sticky className="zone-tooltip">
                <div style={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
                  <div style={{ fontWeight: 700 }}>
                    {shape.name} ·{' '}
                    <span style={{ color: mult >= 1.8 ? '#ff7a1a' : '#10b981' }}>
                      {mult.toFixed(1)}x
                    </span>
                  </div>
                  {z && (
                    <div style={{ color: '#94a3b8', fontSize: 11 }}>
                      {z.requests} req · {z.available_drivers} free
                      {z.forecast != null ? ` · 1h: ${z.forecast.toFixed(1)}x` : ''}
                    </div>
                  )}
                </div>
              </Tooltip>
            </Polygon>
          );
        })}

        {/* Subtle Arterial Highway Guides */}
        {showRoads && (
          <>
            {ROAD_SEGMENTS.map((seg, i) => (
              <Polyline
                key={`road-asphalt-${i}`}
                positions={seg}
                pathOptions={{ color: '#1e293b', weight: 3.2, opacity: 0.28 }}
              />
            ))}
            {ROAD_SEGMENTS.map((seg, i) => (
              <Polyline
                key={`road-lane-${i}`}
                positions={seg}
                pathOptions={{
                  color: '#ffffff',
                  weight: 1,
                  opacity: 0.55,
                  dashArray: '4 6',
                }}
              />
            ))}
          </>
        )}

        {/* Road-Snapped Route Polylines */}
        {/* white outline under each route so it stands out from roads and zone borders */}
        {roadRoutes.map((rt, idx) => (
          <Polyline
            key={`route-casing-${idx}`}
            positions={rt.path}
            pathOptions={{ color: '#ffffff', weight: 7.5, opacity: 0.9 }}
            interactive={false}
          />
        ))}
        {roadRoutes.map((rt, idx) => (
          <Polyline
            key={idx}
            positions={rt.path}
            pathOptions={{
              color: rt.color,
              weight: 3.6,
              opacity: 0.95,
              dashArray: rt.dashed ? '7 6' : undefined,
            }}
          >
            {rt.label && <Tooltip sticky className="zone-tooltip">{rt.label}</Tooltip>}
          </Polyline>
        ))}

        {showRequests &&
          requests.map((req, idx) => (
            <CircleMarker
              key={`req-${idx}`}
              center={[req.lat, req.lon]}
              radius={3}
              pathOptions={{
                color: req.accepted ? '#6366f1' : '#ff3b30',
                fillColor: req.accepted ? '#6366f1' : '#ff3b30',
                fillOpacity: 0.85,
                weight: 0,
              }}
            />
          ))}

        {showCars &&
          cars.map((car) => (
            <AnimatedCarMarker key={car.driver_id} car={car} onSelectCar={onSelectCar} />
          ))}

        {showZoneLabels &&
          zoneShapes.map((shape) => {
            const z = metricMap.get(shape.name);
            const mult = z?.multiplier ?? 1.0;
            const badgeColor = mult >= 1.8 ? '#ff7a1a' : mult >= 1.2 ? '#fbbf24' : '#34d399';
            const labelIcon = L.divIcon({
              className: 'zone-map-label',
              html: `<div class="zone-label-pill"><span>${shape.name}</span><span style="color:${badgeColor}">${mult.toFixed(1)}x</span></div>`,
              iconSize: [90, 20],
              iconAnchor: [45, 10],
            });
            return (
              <Marker
                key={`lbl-${shape.name}`}
                position={[shape.lat, shape.lon]}
                icon={labelIcon}
                interactive={false}
              />
            );
          })}

        {pins.map((p) => (
          <CircleMarker
            key={`pin-${p.label}`}
            center={p.pos}
            radius={9}
            pathOptions={{ color: '#ffffff', weight: 3, fillColor: p.color, fillOpacity: 1 }}
          >
            <Tooltip permanent direction="top" offset={[0, -10]} className="zone-tooltip">
              {p.label}
            </Tooltip>
          </CircleMarker>
        ))}

        {highlightPoint && (
          <CircleMarker
            center={highlightPoint}
            radius={9}
            pathOptions={{
              color: '#ffffff',
              weight: 2.5,
              fillColor: '#ff5500',
              fillOpacity: 1,
            }}
          />
        )}
      </MapContainer>

      <div className="map-legend">
        <span className="legend-item">
          <span className="legend-swatch" style={{ background: '#10b981' }} /> Free
        </span>
        <span className="legend-item">
          <span className="legend-swatch" style={{ background: '#2563eb' }} /> On Trip
        </span>
        <span className="legend-item">
          <span className="legend-swatch" style={{ background: '#ff5500' }} /> Surge / Moving
        </span>
        <span className="legend-item">
          <span className="legend-swatch" style={{ background: '#f59e0b' }} /> Busy
        </span>
      </div>
    </div>
  );
}
