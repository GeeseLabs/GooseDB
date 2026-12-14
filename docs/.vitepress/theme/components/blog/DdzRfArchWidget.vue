<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

type TierKey = 't0' | 't1' | 't2' | 'aqe'
const active = ref<TierKey>('t2')

const tiers = computed(() => [
  {
    key: 't0' as const,
    tabZh: 'Tier 0 · Min/Max',
    tabEn: 'Tier 0 · Min/Max',
    condZh: '全部 Build 边（零额外 S3 读）',
    condEn: 'Every build edge (0 extra S3 reads)',
    buildZh: 'COPY ... (FORMAT parquet, RETURN_STATS)',
    buildEn: 'COPY ... (FORMAT parquet, RETURN_STATS)',
    coordZh: '合并精确 min/max/null_count；0 行直接熔断 Probe',
    coordEn: 'Merge exact min/max/null_count; short-circuit empty builds',
    probeZh: 'WHERE k IS NOT NULL AND k BETWEEN min AND max',
    probeEn: 'WHERE k IS NOT NULL AND k BETWEEN min AND max',
    noteZh: '零 I/O 代价，但在 TPC-H 均匀整型键上过滤后仍横跨 [1, N]，Top-5 仅剪掉 0.1% Shuffle。',
    noteEn: 'Zero extra I/O, but uniform TPC-H integer keys still span [1, N] after filtering—cutting only 0.1% of Top-5 shuffle.',
  },
  {
    key: 't1' as const,
    tabZh: 'Tier 1 · SEMI JOIN 借壳',
    tabEn: 'Tier 1 · SEMI JOIN Hijack',
    condZh: 'Build ≤ 200 万行（零误判）',
    condEn: 'Build ≤ 2M rows (0% false positives)',
    buildZh: 'Build 正常写分桶 Parquet',
    buildEn: 'Normal bucketed Parquet output',
    coordZh: 'SELECT DISTINCT key 压成单个极小 Parquet（Q17 仅 1.04 MiB）',
    coordEn: 'Compact SELECT DISTINCT key into 1 tiny file (1.04 MiB on Q17)',
    probeZh: 'SEMI JOIN read_parquet(keys) → 触发 DuckDB 内部 C++ 动态下推',
    probeEn: 'SEMI JOIN read_parquet(keys) → triggers DuckDB C++ dynamic pushdown',
    noteZh: '把 DuckDB 引擎内部向量化 Hash Semi-Join 借壳唤出来，Q17 直接砍掉 99.86%（693×）Shuffle。',
    noteEn: 'Borrows DuckDB’s internal vectorized hash semi-join pushdown without touching C++, cutting Q17 shuffle by 99.86% (693×).',
  },
  {
    key: 't2' as const,
    tabZh: 'Tier 2 · 64-bit Blocked Bloom',
    tabEn: 'Tier 2 · 64-bit Blocked Bloom',
    condZh: 'Build > 200 万行且未饱和（fp_rate ≤ 0.65）',
    condEn: 'Build > 2M rows & unsaturated (fp_rate ≤ 0.65)',
    buildZh: '热 NVMe 本地算 (w, bit_or(mask)) 局部 Bloom（4M words = 268M bits）',
    buildEn: 'Build local (w, bit_or(mask)) on hot NVMe (4M words = 268M bits)',
    coordZh: 'OR 合并 16 份局部 Bloom；实测 avg(bit_count)/64，fp_rate > 0.65 自动熔断',
    coordEn: 'OR-merge 16 worker files; measure exact fill/fp rate, drop if fp_rate > 0.65',
    probeZh: 'JOIN bloom ON rf.w = w WHERE (rf.bits & mask) = mask',
    probeEn: 'JOIN bloom ON rf.w = w WHERE (rf.bits & mask) = mask',
    noteZh: '纯 SQL 位运算覆盖 Q03/Q05/Q08/Q09/Q21 等数千万行大表；两道饱和熔断拦下 Q18/Q21（15–38 亿行）和 Q09 stage 7（误判率 78.4%）。',
    noteEn: 'Handles 10M–145M row builds purely in SQL; two saturation guards block Q18/Q21 (1.5B–3.8B rows) and Q09 stage 7 (78.4% fp rate).',
  },
  {
    key: 'aqe' as const,
    tabZh: 'AQE · 动态广播',
    tabEn: 'AQE · Dynamic Broadcast',
    condZh: 'Build 实际产出 ≤ 8 MiB 且 Join 边安全',
    condEn: 'Committed build ≤ 8 MiB on safe join edge',
    buildZh: 'Build 提交精确字节数（如 Q17 1.06 MiB / Q21 4.62 MiB）',
    buildEn: 'Build commits exact bytes (e.g. Q17 1.06 MiB / Q21 4.62 MiB)',
    coordZh: '将 Build 升为 Broadcast，并把 Probe 改写为 mode=keep',
    coordEn: 'Promote build to broadcast & rewrite probe stage to mode=keep',
    probeZh: '跳过 16 路哈希重分区，大幅压低下游单任务哈希表峰值内存',
    probeEn: 'Skips 16-way hash repartitioning and halves downstream hash-table RSS',
    noteZh: '22 题共触发 12 次动态广播升级，与饱和熔断合力把峰值 RSS 从 13.71 GiB 压到 7.93 GiB（-42.1%）。',
    noteEn: 'Fired 12 times across 22 queries; combined with saturation guards, drops peak RSS from 13.71 GiB to 7.93 GiB (-42.1%).',
  },
])

const cur = computed(() => tiers.value.find((t) => t.key === active.value) ?? tiers.value[2])
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-ddz-rf-arch">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '过滤层级选择' : 'Filter tier selector'">
          <button
            v-for="t in tiers"
            :key="t.key"
            type="button"
            :aria-pressed="active === t.key"
            @click="active = t.key"
          >
            {{ isZh ? t.tabZh : t.tabEn }}
          </button>
        </div>
      </div>

      <svg
        viewBox="0 0 680 268"
        role="img"
        class="rf-arch-svg"
        :aria-label="
          isZh
            ? '纯 SQL 三层跨 Stage Runtime Filter 与 64-bit Blocked Bloom 位图切分架构图'
            : 'Architecture of pure-SQL three-tier cross-stage runtime filter and 64-bit blocked Bloom bit layout'
        "
      >
        <!-- Flow Boxes: Build -> Coordinator -> Probe -->
        <defs>
          <marker id="rf-arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
            <path d="M 0 1 L 10 5 L 0 9 z" fill="var(--blog-fig-muted)" />
          </marker>
        </defs>

        <!-- Stage 1: Build Workers -->
        <rect x="14" y="18" width="194" height="106" rx="8" fill="var(--blog-fig-neutral)" stroke="var(--blog-fig-blue)" stroke-width="1.5" />
        <text x="26" y="38" font-size="11" font-weight="700" fill="var(--blog-fig-blue)">
          {{ isZh ? '1. Build Workers（16 节点）' : '1. Build Workers (16 nodes)' }}
        </text>
        <text x="26" y="56" font-size="10" fill="var(--blog-fig-muted)">
          {{ isZh ? '先于 Probe 调度完成' : 'Scheduled before Probe' }}
        </text>
        <foreignObject x="24" y="64" width="174" height="54">
          <div xmlns="http://www.w3.org/1999/xhtml" class="rf-box-text">
            {{ isZh ? cur.buildZh : cur.buildEn }}
          </div>
        </foreignObject>

        <line x1="208" y1="71" x2="238" y2="71" stroke="var(--blog-fig-muted)" stroke-width="1.5" marker-end="url(#rf-arrow)" />

        <!-- Stage 2: Coordinator Decision -->
        <rect x="242" y="18" width="196" height="106" rx="8" fill="var(--blog-fig-neutral)" stroke="var(--blog-fig-orange)" stroke-width="1.5" />
        <text x="254" y="38" font-size="11" font-weight="700" fill="var(--blog-fig-orange)">
          {{ isZh ? '2. Coordinator 决策与汇总' : '2. Coordinator Merge & Gate' }}
        </text>
        <text x="254" y="56" font-size="9.5" fill="var(--blog-fig-muted)">
          {{ isZh ? cur.condZh : cur.condEn }}
        </text>
        <foreignObject x="252" y="64" width="176" height="54">
          <div xmlns="http://www.w3.org/1999/xhtml" class="rf-box-text">
            {{ isZh ? cur.coordZh : cur.coordEn }}
          </div>
        </foreignObject>

        <line x1="438" y1="71" x2="468" y2="71" stroke="var(--blog-fig-muted)" stroke-width="1.5" marker-end="url(#rf-arrow)" />

        <!-- Stage 3: Probe Workers -->
        <rect x="472" y="18" width="194" height="106" rx="8" fill="var(--blog-fig-neutral)" stroke="var(--blog-fig-green)" stroke-width="1.5" />
        <text x="484" y="38" font-size="11" font-weight="700" fill="var(--blog-fig-green)">
          {{ isZh ? '3. Probe Workers（SQL 注入）' : '3. Probe Workers (SQL Wrap)' }}
        </text>
        <text x="484" y="56" font-size="10" fill="var(--blog-fig-muted)">
          {{ isZh ? '写 S3 之前裁剪掉非匹配行' : 'Prunes rows before S3 shuffle' }}
        </text>
        <foreignObject x="482" y="64" width="174" height="54">
          <div xmlns="http://www.w3.org/1999/xhtml" class="rf-box-text">
            {{ isZh ? cur.probeZh : cur.probeEn }}
          </div>
        </foreignObject>

        <!-- Bottom: 64-bit Blocked Bloom Hash Layout -->
        <rect x="14" y="142" width="652" height="114" rx="8" fill="none" stroke="var(--blog-fig-line)" stroke-dasharray="4 3" />
        <text x="28" y="162" font-size="11" font-weight="700" class="bf-t-fg">
          {{
            isZh
              ? 'Tier 2 纯 SQL 64-bit Blocked Bloom 位切分：h = hash(k1, k2, ...)'
              : 'Tier 2 Pure-SQL 64-bit Blocked Bloom Bit Layout: h = hash(k1, k2, ...)'
          }}
        </text>

        <!-- Bit fields -->
        <rect x="28" y="174" width="150" height="32" rx="4" fill="var(--blog-fig-neutral)" stroke="var(--blog-fig-line)" />
        <text x="103" y="188" text-anchor="middle" font-size="10" fill="var(--blog-fig-muted)">bits [63 .. 34]</text>
        <text x="103" y="201" text-anchor="middle" font-size="9.5" fill="var(--blog-fig-muted)">{{ isZh ? '未使用' : 'unused' }}</text>

        <rect x="184" y="174" width="234" height="32" rx="4" fill="var(--blog-fig-blue)" fill-opacity="0.16" stroke="var(--blog-fig-blue)" />
        <text x="301" y="188" text-anchor="middle" font-size="10" font-weight="700" fill="var(--blog-fig-blue)">bits [33 .. 12] (22 bits)</text>
        <text x="301" y="201" text-anchor="middle" font-size="9.5" class="bf-t-fg">w = (h &gt;&gt; 12) &amp; 4,194,303</text>

        <rect x="424" y="174" width="110" height="32" rx="4" fill="var(--blog-fig-orange)" fill-opacity="0.16" stroke="var(--blog-fig-orange)" />
        <text x="479" y="188" text-anchor="middle" font-size="10" font-weight="700" fill="var(--blog-fig-orange)">bits [11 .. 6]</text>
        <text x="479" y="201" text-anchor="middle" font-size="9.5" class="bf-t-fg">bit2 = (h &gt;&gt; 6) &amp; 63</text>

        <rect x="540" y="174" width="112" height="32" rx="4" fill="var(--blog-fig-green)" fill-opacity="0.16" stroke="var(--blog-fig-green)" />
        <text x="596" y="188" text-anchor="middle" font-size="10" font-weight="700" fill="var(--blog-fig-green)">bits [5 .. 0]</text>
        <text x="596" y="201" text-anchor="middle" font-size="9.5" class="bf-t-fg">bit1 = h &amp; 63</text>

        <text x="28" y="228" font-size="10" class="bf-t-fg">
          {{
            isZh
              ? 'Parquet Schema: (w UINTEGER, bits UBIGINT) · 4,194,304 words = 268.4M bits（32 MiB 原始位图，Snappy 约 35.5–48.0 MiB）'
              : 'Parquet schema: (w UINTEGER, bits UBIGINT) · 4,194,304 words = 268.4M bits (32 MiB raw, ~35.5–48.0 MiB Snappy)'
          }}
        </text>
        <text x="28" y="244" font-size="9.5" fill="var(--blog-fig-muted)">
          {{
            isZh
              ? '构建：GROUP BY w, bit_or((1<<bit1)|(1<<bit2)) · 校验：fp_rate = fill² > 0.65 自动跳过 · 探测：(rf.bits & mask) = mask'
              : 'Build: GROUP BY w, bit_or((1<<bit1)|(1<<bit2)) · Gate: skip if fp_rate = fill² > 0.65 · Probe: (rf.bits & mask) = mask'
          }}
        </text>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <b>{{ isZh ? cur.tabZh : cur.tabEn }}</b>
        <span class="m"> — {{ isZh ? cur.noteZh : cur.noteEn }}</span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.rf-arch-svg {
  width: 100%;
  height: auto;
  display: block;
}
.rf-box-text {
  font-size: 10.5px;
  line-height: 1.38;
  color: var(--vp-c-text-1);
  font-family: var(--vp-font-family-mono);
  word-break: break-word;
}
</style>
