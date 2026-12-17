<script setup lang="ts">
import { useData, useRoute, withBase } from 'vitepress'
import { computed } from 'vue'

const { lang } = useData()
const route = useRoute()
const isZh = computed(() => lang.value === 'zh-CN' || route.path.startsWith('/zh/'))
</script>

<template>
  <span class="brand-title">
    <img :src="withBase('/goose-logo.svg')" class="light-only" width="28" height="28" alt="" />
    <img :src="withBase('/goose-logo-dark.svg')" class="dark-only" width="28" height="28" alt="" />
    <span class="brand-name">Goose<span>DB</span></span>
    <span
      class="brand-wip-badge"
      :title="
        isZh
          ? '高速施工中：尚未达到生产可用状态，请仅用于评估与实验'
          : 'Under Ultra-Fast Construction: not production-ready yet'
      "
    >
      <span class="brand-wip-dot" aria-hidden="true" />WIP
    </span>
  </span>
</template>
