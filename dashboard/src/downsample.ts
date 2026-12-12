export type Point = [number, number | null];

/**
 * Bounded min/max bucket downsampling; never returns more than `maxPoints` points.
 * Gap-free buckets keep their extremes in original order so spikes survive. Buckets containing
 * missing telemetry keep their first point, one null, and their last point, so no drawn segment
 * ever spans a gap in the original series.
 */
export function downsampleMinMax(points: Point[], maxPoints: number): Point[] {
  if (points.length <= maxPoints || maxPoints < 3) return points;
  const bucket = Math.ceil(points.length / Math.floor(maxPoints / 3));
  const out: Point[] = [];
  for (let start = 0; start < points.length; start += bucket) {
    const end = Math.min(points.length, start + bucket);
    let min = -1, max = -1, gap = -1;
    for (let i = start; i < end; i++) {
      const y = points[i][1];
      if (y == null) { if (gap < 0) gap = i; continue; }
      if (min < 0 || y < points[min][1]!) min = i;
      if (max < 0 || y > points[max][1]!) max = i;
    }
    const keep = gap >= 0 ? [start, gap, end - 1] : [min, max];
    for (const i of [...new Set(keep)].sort((a, b) => a - b)) out.push(points[i]);
  }
  return out;
}
