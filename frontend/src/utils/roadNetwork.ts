export type LatLon = [number, number];

// Key arterial intersections across Islamabad & Rawalpindi
// (Margalla Rd, Jinnah Ave, 7th/9th Ave, Srinagar Hwy, IJP Rd, Islamabad Expy, Murree Rd, GT Rd)
const NODES: Record<string, LatLon> = {
  // Northern / Sector Spine (F-6, F-7, Blue Area, F-10)
  margalla_f6: [33.7335, 73.0760],
  margalla_f7: [33.7265, 73.0530],
  margalla_f8: [33.7185, 73.0330],
  margalla_f10: [33.7025, 73.0080],

  jinnah_f6: [33.7235, 73.0790],
  jinnah_blue: [33.7120, 73.0600],
  jinnah_f7: [33.7195, 73.0525],
  jinnah_f8: [33.7045, 73.0345],
  jinnah_f10: [33.6945, 73.0125],

  // Srinagar / Kashmir Highway Spine
  srinagar_zero: [33.6940, 73.0650],
  srinagar_7th: [33.6995, 73.0490],
  srinagar_g9: [33.6880, 73.0300],
  srinagar_g10: [33.6805, 73.0140],
  srinagar_g11: [33.6685, 72.9990],

  // IJP Road & Southern Sectors (I-8, Faizabad)
  faizabad: [33.6635, 73.0840],
  i8_markaz: [33.6680, 73.0750],
  ijp_9th: [33.6605, 73.0480],
  ijp_g11: [33.6495, 73.0120],

  // Rawalpindi Corridor (Murree Rd -> Saddar -> Peshawar Rd)
  murree_6th: [33.6420, 73.0720],
  murree_committee: [33.6140, 73.0610],
  saddar_center: [33.5970, 73.0480],
  kutchery: [33.5840, 73.0660],

  // Islamabad Expressway -> DHA & Bahria Town
  expy_koral: [33.6120, 73.1120],
  expy_gulberg: [33.5750, 73.1360],
  gt_rawat_jct: [33.5480, 73.1320],
  dha_center: [33.5300, 73.1600],
  bahria_center: [33.5250, 73.0950],
};

const EDGES: [string, string][] = [
  // Margalla Rd
  ['margalla_f6', 'margalla_f7'],
  ['margalla_f7', 'margalla_f8'],
  ['margalla_f8', 'margalla_f10'],

  // Jinnah Ave
  ['jinnah_f6', 'jinnah_blue'],
  ['jinnah_blue', 'jinnah_f7'],
  ['jinnah_f7', 'jinnah_f8'],
  ['jinnah_f8', 'jinnah_f10'],

  // North-South Avenues (7th Ave, 9th Ave, 10th Ave)
  ['margalla_f6', 'jinnah_f6'],
  ['jinnah_f6', 'srinagar_zero'],
  ['margalla_f7', 'jinnah_f7'],
  ['jinnah_f7', 'srinagar_7th'],
  ['jinnah_blue', 'srinagar_zero'],
  ['margalla_f8', 'jinnah_f8'],
  ['jinnah_f8', 'srinagar_g9'],
  ['margalla_f10', 'jinnah_f10'],
  ['jinnah_f10', 'srinagar_g10'],

  // Srinagar Hwy
  ['srinagar_zero', 'srinagar_7th'],
  ['srinagar_7th', 'srinagar_g9'],
  ['srinagar_g9', 'srinagar_g10'],
  ['srinagar_g10', 'srinagar_g11'],

  // 9th Ave & IJP Rd
  ['srinagar_zero', 'faizabad'],
  ['faizabad', 'i8_markaz'],
  ['i8_markaz', 'ijp_9th'],
  ['srinagar_g9', 'ijp_9th'],
  ['ijp_9th', 'ijp_g11'],
  ['srinagar_g11', 'ijp_g11'],

  // Rawalpindi Murree Rd & Kutchery
  ['faizabad', 'murree_6th'],
  ['i8_markaz', 'murree_6th'],
  ['murree_6th', 'murree_committee'],
  ['murree_committee', 'saddar_center'],
  ['ijp_9th', 'saddar_center'],
  ['saddar_center', 'kutchery'],

  // Expressway & GT Rd to DHA / Bahria
  ['faizabad', 'expy_koral'],
  ['expy_koral', 'expy_gulberg'],
  ['expy_gulberg', 'gt_rawat_jct'],
  ['gt_rawat_jct', 'dha_center'],
  ['gt_rawat_jct', 'bahria_center'],
  ['kutchery', 'bahria_center'],
  ['saddar_center', 'bahria_center'],
  ['dha_center', 'bahria_center'],
];

function distKm(a: LatLon, b: LatLon): number {
  const dLat = (b[0] - a[0]) * 110.57;
  const dLon = (b[1] - a[1]) * 92.5;
  return Math.hypot(dLat, dLon);
}

const ADJ: Record<string, { to: string; w: number }[]> = {};
for (const k of Object.keys(NODES)) ADJ[k] = [];
for (const [u, v] of EDGES) {
  const w = distKm(NODES[u], NODES[v]);
  ADJ[u].push({ to: v, w });
  ADJ[v].push({ to: u, w });
}

export const ROAD_SEGMENTS: [LatLon, LatLon][] = EDGES.map(([u, v]) => [NODES[u], NODES[v]]);

function nearestNode(pt: LatLon): string {
  let best = '';
  let bestD = Infinity;
  for (const [id, coord] of Object.entries(NODES)) {
    const d = distKm(pt, coord);
    if (d < bestD) {
      bestD = d;
      best = id;
    }
  }
  return best;
}

const pathCache = new Map<string, LatLon[]>();

function dijkstra(start: string, end: string): string[] {
  if (start === end) return [start];
  const dist = new Map<string, number>();
  const prev = new Map<string, string>();
  const unvisited = new Set(Object.keys(NODES));
  dist.set(start, 0);

  while (unvisited.size > 0) {
    let u: string | null = null;
    let minD = Infinity;
    for (const id of unvisited) {
      const d = dist.get(id) ?? Infinity;
      if (d < minD) {
        minD = d;
        u = id;
      }
    }
    if (!u || u === end || minD === Infinity) break;
    unvisited.delete(u);

    for (const edge of ADJ[u]) {
      if (!unvisited.has(edge.to)) continue;
      const alt = minD + edge.w;
      if (alt < (dist.get(edge.to) ?? Infinity)) {
        dist.set(edge.to, alt);
        prev.set(edge.to, u);
      }
    }
  }

  const route: string[] = [];
  let curr: string | undefined = end;
  while (curr) {
    route.unshift(curr);
    curr = prev.get(curr);
  }
  return route[0] === start ? route : [start, end];
}

export function findRoadPath(from: LatLon, to: LatLon): LatLon[] {
  const direct = distKm(from, to);
  if (direct < 0.7) return [from, to];

  const startNode = nearestNode(from);
  const endNode = nearestNode(to);
  const key = `${startNode}->${endNode}`;
  let spine = pathCache.get(key);
  if (!spine) {
    spine = dijkstra(startNode, endNode).map((id) => NODES[id]);
    pathCache.set(key, spine);
  }
  return [from, ...spine, to];
}

export function bearingDeg(a: LatLon, b: LatLon): number {
  const dLon = (b[1] - a[1]) * Math.cos(((a[0] + b[0]) / 2) * (Math.PI / 180));
  const dLat = b[0] - a[0];
  if (Math.abs(dLat) < 1e-8 && Math.abs(dLon) < 1e-8) return 0;
  const rad = Math.atan2(dLon, dLat);
  return ((rad * 180) / Math.PI + 360) % 360;
}

export function interpolateAlongPath(
  path: LatLon[],
  progress: number
): { pos: LatLon; bearing: number } {
  if (path.length === 0) return { pos: [33.68, 73.06], bearing: 0 };
  if (path.length === 1) return { pos: path[0], bearing: 0 };
  if (progress <= 0) return { pos: path[0], bearing: bearingDeg(path[0], path[1]) };
  if (progress >= 1) {
    return {
      pos: path[path.length - 1],
      bearing: bearingDeg(path[path.length - 2], path[path.length - 1]),
    };
  }

  const segLengths: number[] = [];
  let total = 0;
  for (let i = 0; i < path.length - 1; i++) {
    const d = distKm(path[i], path[i + 1]);
    segLengths.push(d);
    total += d;
  }
  if (total <= 0) return { pos: path[0], bearing: 0 };

  let target = progress * total;
  for (let i = 0; i < segLengths.length; i++) {
    const len = segLengths[i];
    if (target <= len || i === segLengths.length - 1) {
      const t = len > 0 ? target / len : 0;
      return {
        pos: [
          path[i][0] + (path[i + 1][0] - path[i][0]) * t,
          path[i][1] + (path[i + 1][1] - path[i][1]) * t,
        ],
        bearing: bearingDeg(path[i], path[i + 1]),
      };
    }
    target -= len;
  }
  return {
    pos: path[path.length - 1],
    bearing: bearingDeg(path[path.length - 2], path[path.length - 1]),
  };
}
