---
layout: page
title: 算子与函数性能基准
description: GooseDB 逐算子、逐函数微基准。每个用例是一条结果经过校验的确定性 SQL，在 release 构建上测量中位延迟、吞吐、核并行度与峰值内存。
source: /benchmarks/operators
hasTranslation: true
---

<script setup>
import OpsFuncsBench from '../../.vitepress/theme/components/OpsFuncsBench.vue'
</script>

<OpsFuncsBench lang="zh" />
