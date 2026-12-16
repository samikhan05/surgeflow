import type {
  CityState,
  ControlState,
  DriverAdviceResponse,
  RiderQuoteResponse,
  ZoneShape,
} from './types';

async function getJson<T>(url: string): Promise<T> {
  const res = await fetch(url);
  if (!res.ok) throw new Error(`API ${res.status}`);
  return res.json();
}

export const api = {
  zones: () => getJson<{ zones: ZoneShape[] }>('/api/zones'),
  state: () => getJson<CityState>('/api/state'),
  history: (zone: string) =>
    getJson<{
      zone: string;
      series: {
        time: string;
        multiplier: number;
        target: number;
        requests: number;
        drivers: number;
      }[];
    }>(`/api/history?zone=${encodeURIComponent(zone)}`),
  driverAdvice: (params: { driver_id?: string; zone?: string }) => {
    const q = new URLSearchParams();
    if (params.driver_id) q.set('driver_id', params.driver_id);
    if (params.zone) q.set('zone', params.zone);
    return getJson<DriverAdviceResponse>(`/api/driver-advice?${q.toString()}`);
  },
  riderQuote: (pickup: string, dropoff: string) =>
    getJson<RiderQuoteResponse>(
      `/api/rider-quote?pickup=${encodeURIComponent(pickup)}&dropoff=${encodeURIComponent(dropoff)}`
    ),
  results: () => getJson<Record<string, any>>('/api/results'),
  updateControl: async (patch: Partial<ControlState>) => {
    const res = await fetch('/api/control', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(patch),
    });
    if (!res.ok) throw new Error(`API ${res.status}`);
    return res.json();
  },
};
