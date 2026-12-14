// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

export interface DdzAblationRow {
  id: 'SUM' | 'Q05' | 'Q09' | 'Q17' | 'Q18' | 'Q21'
  labelZh: string
  labelEn: string
  offWallS: number
  minmaxWallS: number
  bloomWallS: number
  autoWallS: number
  offShufGib: number
  minmaxShufGib: number
  bloomShufGib: number
  autoShufGib: number
  offRssGib: number
  minmaxRssGib: number
  bloomRssGib: number
  autoRssGib: number
  noteZh: string
  noteEn: string
}

export const DDZ_RF_ABLATION: readonly DdzAblationRow[] = [
  {
    id: 'SUM',
    labelZh: 'Top-5 合计',
    labelEn: 'Top-5 Sum',
    offWallS: 388.37,
    minmaxWallS: 386.01,
    bloomWallS: 270.52,
    autoWallS: 241.84,
    offShufGib: 482.76,
    minmaxShufGib: 482.4,
    bloomShufGib: 140.25,
    autoShufGib: 141.6,
    offRssGib: 13.71,
    minmaxRssGib: 13.9,
    bloomRssGib: 13.46,
    autoRssGib: 7.93,
    noteZh: 'Min/Max -0.1%；纯 Bloom 省 342.5G；Full Auto 再省 28.7s 且 RSS 腰斩。',
    noteEn: 'Min/max -0.1%; Bloom -342.5G; Auto saves 28.7s more & cuts RSS 42.1%.',
  },
  {
    id: 'Q05',
    labelZh: 'Q05',
    labelEn: 'Q05',
    offWallS: 62.16,
    minmaxWallS: 59.63,
    bloomWallS: 37.02,
    autoWallS: 38.68,
    offShufGib: 79.17,
    minmaxShufGib: 78.6,
    bloomShufGib: 9.88,
    autoShufGib: 9.88,
    offRssGib: 6.33,
    minmaxRssGib: 6.33,
    bloomRssGib: 6.01,
    autoRssGib: 6.18,
    noteZh: '3 道 Blocked Bloom，Shuffle -87.5%（79.2 → 9.9G），1.61×。',
    noteEn: '3 Blocked Blooms, shuffle -87.5% (79.2 → 9.9G), 1.61×.',
  },
  {
    id: 'Q09',
    labelZh: 'Q09',
    labelEn: 'Q09',
    offWallS: 101.72,
    minmaxWallS: 111.14,
    bloomWallS: 54.91,
    autoWallS: 51.58,
    offShufGib: 152.3,
    minmaxShufGib: 152.3,
    bloomShufGib: 41.08,
    autoShufGib: 42.44,
    offRssGib: 11.99,
    minmaxRssGib: 12.01,
    bloomRssGib: 6.28,
    autoRssGib: 6.31,
    noteZh: 'Auto 跳过 78.4% 误判边，比纯 Bloom 快 3.3s，1.97×。',
    noteEn: 'Auto skips 78.4% fp edge, beating Bloom-only by 3.3s (1.97×).',
  },
  {
    id: 'Q17',
    labelZh: 'Q17',
    labelEn: 'Q17',
    offWallS: 74.23,
    minmaxWallS: 70.75,
    bloomWallS: 31.94,
    autoWallS: 29.42,
    offShufGib: 103.56,
    minmaxShufGib: 103.56,
    bloomShufGib: 0.15,
    autoShufGib: 0.15,
    offRssGib: 5.57,
    minmaxRssGib: 5.52,
    bloomRssGib: 4.6,
    autoRssGib: 4.59,
    noteZh: '1.04 MiB 单文件 Semi-Join + AQE，Shuffle -99.86%（693×），2.52×。',
    noteEn: '1.04 MiB Semi-Join + AQE; shuffle -99.86% (693×), 2.52×.',
  },
  {
    id: 'Q18',
    labelZh: 'Q18',
    labelEn: 'Q18',
    offWallS: 59.46,
    minmaxWallS: 56.83,
    bloomWallS: 54.72,
    autoWallS: 48.06,
    offShufGib: 50.51,
    minmaxShufGib: 50.51,
    bloomShufGib: 35.86,
    autoShufGib: 35.86,
    offRssGib: 7.99,
    minmaxRssGib: 7.93,
    bloomRssGib: 7.98,
    autoRssGib: 7.93,
    noteZh: 'Auto 跳过 15 亿行饱和边 + AQE 广播，比纯 Bloom 快 6.7s。',
    noteEn: 'Auto skips 1.5B-row saturated edge + AQE, saving 6.7s over Bloom.',
  },
  {
    id: 'Q21',
    labelZh: 'Q21',
    labelEn: 'Q21',
    offWallS: 90.8,
    minmaxWallS: 87.67,
    bloomWallS: 91.94,
    autoWallS: 74.11,
    offShufGib: 97.22,
    minmaxShufGib: 97.44,
    bloomShufGib: 53.29,
    autoShufGib: 53.28,
    offRssGib: 13.71,
    minmaxRssGib: 13.9,
    bloomRssGib: 13.46,
    autoRssGib: 7.74,
    noteZh: '纯 Bloom 饱和反慢 1.1s；Auto 熔断 + AQE 降至 74.1s / 7.7G RSS。',
    noteEn: 'Bloom-only regresses +1.1s; Auto skips + AQE hits 74.1s / 7.7G RSS.',
  },
]

export interface DdzQueryRow {
  q: string
  baseS: number
  rfS: number
  baseShufMib: number
  rfShufMib: number
  gooseS3S?: number
  gooseTcpS?: number
  tierSummaryZh: string
  tierSummaryEn: string
}

export const DDZ_RF_22Q: readonly DdzQueryRow[] = [
  { q: 'Q01', baseS: 12.25, rfS: 15.25, baseShufMib: 0.1, rfShufMib: 0.1, gooseS3S: 7.02, gooseTcpS: 5.85, tierSummaryZh: '无 RF 边（S3 冷读抖动）', tierSummaryEn: 'No RF edges (S3 cold-read jitter)' },
  { q: 'Q02', baseS: 37.58, rfS: 39.65, baseShufMib: 37475.1, rfShufMib: 18818.1, gooseS3S: 8.63, gooseTcpS: 5.0, tierSummaryZh: '4 Semi + 1 Bloom + 2 AQE（18 Stage 屏障反慢 2.07 s）', tierSummaryEn: '4 Semi + 1 Bloom + 2 AQE (18-stage barriers +2.07 s)' },
  { q: 'Q03', baseS: 36.02, rfS: 35.81, baseShufMib: 33747.4, rfShufMib: 15039.3, gooseS3S: 21.45, gooseTcpS: 14.01, tierSummaryZh: '2 Bloom（Shuffle -55.4%）', tierSummaryEn: '2 Bloom (shuffle -55.4%)' },
  { q: 'Q04', baseS: 29.25, rfS: 27.71, baseShufMib: 8243.4, rfShufMib: 1659.1, tierSummaryZh: '1 Bloom（Shuffle -79.9%）', tierSummaryEn: '1 Bloom (shuffle -79.9%)' },
  { q: 'Q05', baseS: 62.16, rfS: 38.68, baseShufMib: 81071.7, rfShufMib: 10120.0, gooseS3S: 26.45, gooseTcpS: 17.81, tierSummaryZh: '3 Bloom（Shuffle -87.5%，1.61×）', tierSummaryEn: '3 Bloom (shuffle -87.5%, 1.61×)' },
  { q: 'Q06', baseS: 10.89, rfS: 11.24, baseShufMib: 0.0, rfShufMib: 0.0, gooseS3S: 4.35, gooseTcpS: 3.64, tierSummaryZh: '无 RF 边（纯 S3 扫描）', tierSummaryEn: 'No RF edges (scan only)' },
  { q: 'Q07', baseS: 48.31, rfS: 38.64, baseShufMib: 50145.5, rfShufMib: 12068.4, gooseS3S: 23.69, gooseTcpS: 14.63, tierSummaryZh: '1 Semi + 2 Bloom + 1 AQE（1.25×）', tierSummaryEn: '1 Semi + 2 Bloom + 1 AQE (1.25×)' },
  { q: 'Q08', baseS: 74.01, rfS: 58.81, baseShufMib: 126664.8, rfShufMib: 47759.6, gooseS3S: 25.64, gooseTcpS: 15.93, tierSummaryZh: '4 Bloom（Shuffle -62.3%，1.26×）', tierSummaryEn: '4 Bloom (shuffle -62.3%, 1.26×)' },
  { q: 'Q09', baseS: 101.72, rfS: 51.58, baseShufMib: 155957.3, rfShufMib: 43455.0, gooseS3S: 43.39, gooseTcpS: 23.99, tierSummaryZh: '3 Bloom + 1 熔断跳过（省 109.9 GiB，1.97×）', tierSummaryEn: '3 Bloom + 1 saturated skip (saved 109.9 GiB, 1.97×)' },
  { q: 'Q10', baseS: 42.06, rfS: 37.98, baseShufMib: 29849.9, rfShufMib: 12812.5, tierSummaryZh: '2 Bloom（Shuffle -57.1%）', tierSummaryEn: '2 Bloom (shuffle -57.1%)' },
  { q: 'Q11', baseS: 20.41, rfS: 16.28, baseShufMib: 19732.4, rfShufMib: 1150.5, gooseS3S: 5.24, gooseTcpS: 3.23, tierSummaryZh: '2 Semi + 2 AQE（Shuffle -94.2%，1.25×）', tierSummaryEn: '2 Semi + 2 AQE (shuffle -94.2%, 1.25×)' },
  { q: 'Q12', baseS: 30.4, rfS: 29.58, baseShufMib: 6760.4, rfShufMib: 607.1, tierSummaryZh: '1 Bloom（Shuffle -91.0%）', tierSummaryEn: '1 Bloom (shuffle -91.0%)' },
  { q: 'Q13', baseS: 24.54, rfS: 22.02, baseShufMib: 15793.2, rfShufMib: 15793.2, tierSummaryZh: '1 Bloom（LEFT JOIN 保留左侧）', tierSummaryEn: '1 Bloom (LEFT JOIN keeps left side)' },
  { q: 'Q14', baseS: 15.56, rfS: 17.97, baseShufMib: 1797.1, rfShufMib: 1232.4, tierSummaryZh: '1 Bloom（小 Shuffle 不抵合并开销）', tierSummaryEn: '1 Bloom (small shuffle < merge overhead)' },
  { q: 'Q15', baseS: 17.5, rfS: 20.15, baseShufMib: 2100.7, rfShufMib: 1977.7, tierSummaryZh: '1 Semi + 1 Bloom + 1 AQE（小 Shuffle）', tierSummaryEn: '1 Semi + 1 Bloom + 1 AQE (small shuffle)' },
  { q: 'Q16', baseS: 12.58, rfS: 14.79, baseShufMib: 5454.4, rfShufMib: 1876.3, tierSummaryZh: '1 Bloom（小 Shuffle 过路费）', tierSummaryEn: '1 Bloom (merge overhead on small shuffle)' },
  { q: 'Q17', baseS: 74.23, rfS: 29.42, baseShufMib: 106042.0, rfShufMib: 153.0, gooseS3S: 7.12, gooseTcpS: 5.33, tierSummaryZh: '2 Semi + 2 AQE（Shuffle -99.86%，2.52×）', tierSummaryEn: '2 Semi + 2 AQE (shuffle -99.86%, 2.52×)' },
  { q: 'Q18', baseS: 59.46, rfS: 48.06, baseShufMib: 51718.2, rfShufMib: 36715.5, gooseS3S: 27.26, gooseTcpS: 21.62, tierSummaryZh: '2 Semi + 1 熔断 + 2 AQE（1.24×）', tierSummaryEn: '2 Semi + 1 skip + 2 AQE (1.24×)' },
  { q: 'Q19', baseS: 23.67, rfS: 23.9, baseShufMib: 1489.9, rfShufMib: 6.8, tierSummaryZh: '1 Semi + 1 AQE（Shuffle -99.5%）', tierSummaryEn: '1 Semi + 1 AQE (shuffle -99.5%)' },
  { q: 'Q20', baseS: 28.68, rfS: 28.96, baseShufMib: 10763.2, rfShufMib: 537.0, gooseS3S: 17.49, gooseTcpS: 21.33, tierSummaryZh: '1 Semi + 2 Bloom（Shuffle -95.0%）', tierSummaryEn: '1 Semi + 2 Bloom (shuffle -95.0%)' },
  { q: 'Q21', baseS: 90.8, rfS: 74.11, baseShufMib: 99553.7, rfShufMib: 54557.8, gooseS3S: 34.9, gooseTcpS: 24.52, tierSummaryZh: '1 Semi + 2 Bloom + 1 熔断 + 1 AQE（1.23×）', tierSummaryEn: '1 Semi + 2 Bloom + 1 skip + 1 AQE (1.23×)' },
  { q: 'Q22', baseS: 27.14, rfS: 16.16, baseShufMib: 9269.6, rfShufMib: 2063.7, gooseS3S: 9.97, gooseTcpS: 3.29, tierSummaryZh: '1 Bloom（Shuffle -77.7%，1.68×）', tierSummaryEn: '1 Bloom (shuffle -77.7%, 1.68×)' },
]

export interface EngineCompareRow {
  id: string
  labelZh: string
  labelEn: string
  wallS: number
  shuffleGib: number
  peakRssGib: number
  tone: 'blue' | 'teal' | 'orange' | 'muted'
  subZh: string
  subEn: string
}

export const DDZ_ENGINE_COMPARE: readonly EngineCompareRow[] = [
  {
    id: 'goose-tcp',
    labelZh: 'GooseDB Direct TCP',
    labelEn: 'GooseDB Direct TCP',
    wallS: 245.95,
    shuffleGib: 254.5,
    peakRssGib: 9.11,
    tone: 'blue',
    subZh: '1.00× · 零溢写',
    subEn: '1.00× · 0 spill',
  },
  {
    id: 'goose-s3',
    labelZh: 'GooseDB S3 Shuffle',
    labelEn: 'GooseDB S3 Shuffle',
    wallS: 379.01,
    shuffleGib: 282.9,
    peakRssGib: 6.31,
    tone: 'teal',
    subZh: '1.54× · Frame + LZ4',
    subEn: '1.54× · Frame + LZ4',
  },
  {
    id: 'ddz-rf',
    labelZh: 'duckdb-scales + SQL RF',
    labelEn: 'duckdb-scales + SQL RF',
    wallS: 696.74,
    shuffleGib: 271.88,
    peakRssGib: 7.93,
    tone: 'orange',
    subZh: '2.83× · 三层 RF + AQE',
    subEn: '2.83× · 3-tier RF + AQE',
  },
  {
    id: 'ddz-base',
    labelZh: 'duckdb-scales 基线',
    labelEn: 'duckdb-scales Baseline',
    wallS: 879.24,
    shuffleGib: 833.62,
    peakRssGib: 13.71,
    tone: 'muted',
    subZh: '3.57× · 无 RF',
    subEn: '3.57× · No RF',
  },
]
