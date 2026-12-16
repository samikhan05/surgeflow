export interface ZoneShape {
  name: string;
  lat: number;
  lon: number;
  type: 'office' | 'commercial' | 'residential';
  polygon: [number, number][];
}

export interface ZoneMetric {
  zone: string;
  type: string;
  lat: number;
  lon: number;
  multiplier: number;
  prev_multiplier: number;
  target_multiplier: number;
  status: 'normal' | 'busy' | 'surge';
  requests: number;
  available_drivers: number;
  total_drivers: number;
  ratio: number;
  forecast: number | null;
  forecast_trend: 'up' | 'down' | 'flat' | null;
  rainy: boolean;
  event: boolean;
}

export interface CarPosition {
  driver_id: string;
  status: 'available' | 'on_trip' | 'repositioning';
  zone: string;
  dest_zone: string | null;
  lat: number;
  lon: number;
  from_lat?: number;
  from_lon?: number;
  to_lat: number | null;
  to_lon: number | null;
  leg_start_ms?: number;
  leg_end_ms?: number;
}

export interface RideRequestDot {
  lat: number;
  lon: number;
  zone: string;
  accepted: boolean;
}

export interface RebalanceMove {
  from: string;
  to: string;
  drivers: number;
  eta_min: number;
  gain_pkr: number;
  price_arrival: number;
}

export interface ControlState {
  weather: 'clear' | 'rain';
  rain_zones: string[];
  rain_intensity: 'light' | 'heavy';
  event_zone: string | null;
  fixed_hour: number | null;
  rate_scale: number;
  late_pct: number;
  dup_pct: number;
}

export interface SimStatus {
  city_clock: string;
  city_hour: number;
  events_per_sec: number;
  drivers_total: number;
  drivers_online: number;
  drivers_free: number;
  drivers_on_trip: number;
  drivers_repositioning: number;
  riders_waiting: number;
  requests: number;
  accepted: number;
  declined: number;
  cancelled: number;
  send_failures: number;
}

export interface CityState {
  timestamp_ms: number;
  control: ControlState;
  rain_zones: string[];
  sim_status: SimStatus | null;
  kafka_connected: boolean;
  kafka_messages: number;
  spark_health: {
    running: boolean;
    rows_per_sec?: number;
    batch_ms?: number;
    restarts?: number;
    late_dropped?: number;
    series?: {
      batch_id: number;
      input_rows_per_sec: number;
      processed_rows_per_sec: number;
      batch_duration_ms: number;
    }[];
  };
  forecast_health: {
    running: boolean;
    mae: number | null;
    persistence_mae: number | null;
  };
  kpis: {
    avg_price: number;
    avg_delta: number;
    surge_zones: number;
    total_zones: number;
    total_requests: number;
    free_drivers: number;
    cancel_pct: number | null;
    declined_pct: number | null;
    latency_s: number;
  } | null;
  zones: ZoneMetric[];
  sparklines: {
    window_end_ms: number;
    avg_price: number;
    surge_count: number;
    requests: number;
    free: number;
    latency_s: number;
  }[];
  alerts: {
    zone: string;
    severity: 'surge' | 'forecast';
    title: string;
    detail: string;
  }[];
  rebalance_moves: RebalanceMove[];
  cars: CarPosition[];
  requests: RideRequestDot[];
}

export interface DriverOption {
  zone: string;
  stay: boolean;
  km: number;
  eta_min: number;
  price_now: number;
  price_arrival: number;
  predicted: number | null;
  riders_per_driver: number;
  ride_chance: number;
  trip_fare_pkr: number;
  fuel_pkr: number;
  gain_pkr: number;
  reachable: boolean;
}

export interface DriverAdviceResponse {
  title: string;
  driver_id: string | null;
  here: string;
  lat: number;
  lon: number;
  note: string | null;
  stay: DriverOption;
  best_moves: DriverOption[];
  all_options: DriverOption[];
  max_eta_min: number;
  cars: CarPosition[];
  error?: string;
}

export interface RiderQuoteResponse {
  pickup: string;
  dropoff: string;
  multiplier: number;
  status: 'normal' | 'busy' | 'surge';
  km: number;
  trip_min: number;
  rainy: boolean;
  base_pkr: number;
  per_km_pkr: number;
  min_pkr: number;
  normal_fare_pkr: number;
  fare_pkr: number;
  surge_extra_pkr: number;
  eta_min: number | null;
  nearest_car: CarPosition | null;
  nearest_km: number | null;
  accept_pct: number;
  tip: string;
  forecast_steps: { label: string; price: number; fare_pkr: number }[];
  error?: string;
}
