import type { CacheStats, CacheStatsResponse } from "../types";

export interface AggregateCacheSummary {
  activeNodes: number;
  l1Hits: number;
  l2Hits: number;
  l2Misses: number;
  hitPct: number | null;
  managedMemoryBytes: number;
  managedMemoryLimitBytes: number;
  memoryPct: number;
  peakDiskBytes: number;
  upstreamBytes: number;
  overloads: number;
}

export function summarizeCacheStats(cache: CacheStatsResponse | null | undefined): AggregateCacheSummary {
  const coord = cache?.coordinator ?? null;
  const workerStats = Object.values(cache?.workers ?? {});
  const allTiers: CacheStats[] = [...(coord ? [coord] : []), ...workerStats];

  const l1Hits = allTiers.reduce((a, s) => a + s.l1_hits, 0);
  const l2Hits = allTiers.reduce((a, s) => a + s.l2_hits, 0);
  const l2Misses = allTiers.reduce((a, s) => a + s.l2_misses, 0);
  const lookups = l1Hits + l2Hits + l2Misses;
  const hitPct = lookups > 0 ? ((l1Hits + l2Hits) / lookups) * 100 : null;

  const managedMemoryBytes = allTiers.reduce((a, s) => a + s.managed_memory_bytes, 0);
  const managedMemoryLimitBytes = allTiers.reduce((a, s) => a + s.managed_memory_limit_bytes, 0);
  const memoryPct =
    managedMemoryLimitBytes > 0 ? Math.min(100, (managedMemoryBytes / managedMemoryLimitBytes) * 100) : 0;

  const peakDiskBytes = allTiers.reduce((a, s) => a + s.peak_disk_bytes, 0);
  const upstreamBytes = allTiers.reduce((a, s) => a + s.inner_bytes_transferred, 0);
  const overloads = allTiers.reduce((a, s) => a + s.l2_read_overloads + s.write_rejections + s.bypasses, 0);

  return {
    activeNodes: allTiers.length,
    l1Hits,
    l2Hits,
    l2Misses,
    hitPct,
    managedMemoryBytes,
    managedMemoryLimitBytes,
    memoryPct,
    peakDiskBytes,
    upstreamBytes,
    overloads,
  };
}
