<script lang="ts">
  import {
    extractErrorMessage,
    fmt,
    formatBytes,
    formatDuration,
    formatRelativeTime,
    formatSpeed,
    getDictionary,
  } from '../../lib/i18n';
  import {
    clearRecentActivity,
    freeUnpinnedCache,
    openSyncRoot,
    resolveConflict,
    setSyncPaused,
    triggerSyncNow,
  } from '../../lib/ipc';
  import { pushToast } from '../../lib/ui.svelte';
  import type {
    ConflictResolution,
    DashboardOverview,
    Language,
    SyncConflict,
    TransferItem,
  } from '../../lib/types';
  import Icon from '../Icon.svelte';
  import Modal from '../Modal.svelte';

  let {
    lang,
    dashboard,
    transfers,
    hasLiveTransfers = false,
    conflicts,
    onRefresh,
  }: {
    lang: Language;
    dashboard: DashboardOverview;
    transfers: TransferItem[];
    hasLiveTransfers?: boolean;
    conflicts: SyncConflict[];
    onRefresh: () => Promise<void>;
  } = $props();

  const t = $derived(getDictionary(lang));

  let busyPause = $state(false);
  let busySync = $state(false);
  let busyFree = $state(false);
  let confirmFreeOpen = $state(false);
  let resolvingId = $state<string | null>(null);

  const cacheLimit = $derived(Math.max(1, dashboard.cache.limitBytes));
  const pinnedPct = $derived(Math.min(100, (dashboard.cache.pinnedBytes / cacheLimit) * 100));
  const unpinnedPct = $derived(
    Math.min(100 - pinnedPct, (dashboard.cache.hydratedUnpinnedBytes / cacheLimit) * 100),
  );
  const usedPct = $derived(
    Math.min(100, Math.round((dashboard.cache.totalOnDiskBytes / cacheLimit) * 100)),
  );
  const unresolvedConflicts = $derived(conflicts.filter((c) => c.resolution === 'unresolved'));
  const displayTransfers = $derived(hasLiveTransfers ? transfers : dashboard.activeTransfers);

  async function handleOpenFolder() {
    try {
      await openSyncRoot();
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    }
  }

  async function handleTogglePause() {
    busyPause = true;
    try {
      await setSyncPaused(!dashboard.syncPaused);
      await onRefresh();
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyPause = false;
    }
  }

  async function handleSyncNow() {
    busySync = true;
    try {
      await triggerSyncNow();
      await onRefresh();
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busySync = false;
    }
  }

  async function handleFreeCache() {
    busyFree = true;
    try {
      const res = await freeUnpinnedCache();
      confirmFreeOpen = false;
      pushToast(
        fmt(t.overview.freedToast, {
          bytes: formatBytes(res.bytesFreed),
          files: res.filesDehydrated,
        }),
        'success',
      );
      await onRefresh();
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyFree = false;
    }
  }

  async function handleResolveConflict(id: string, resolution: ConflictResolution) {
    resolvingId = id;
    try {
      await resolveConflict(id, resolution);
      await onRefresh();
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      resolvingId = null;
    }
  }

  async function handleClearActivity() {
    try {
      await clearRecentActivity();
      await onRefresh();
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    }
  }

  function transferPct(tx: TransferItem): number {
    return tx.bytesTotal > 0 ? Math.min(100, (tx.bytesDone / tx.bytesTotal) * 100) : 0;
  }

  function directionLabel(dir: TransferItem['direction']) {
    if (dir === 'upload') return t.overview.dirUpload;
    if (dir === 'download') return t.overview.dirDownload;
    if (dir === 'mirror') return t.overview.dirMirror;
    return t.overview.dirCompact;
  }

  function activityIcon(kind: DashboardOverview['recentActivity'][number]['kind']) {
    switch (kind) {
      case 'upload':
        return 'upload' as const;
      case 'download':
        return 'download' as const;
      case 'delete':
        return 'trash' as const;
      case 'restore':
        return 'restore' as const;
      case 'conflict':
        return 'warning' as const;
      case 'mirror':
        return 'swap' as const;
      case 'backup':
        return 'shield' as const;
      case 'error':
        return 'error' as const;
      default:
        return 'info' as const;
    }
  }
</script>

<div class="space-y-4 tm-fade-in">
  <!-- Header -->
  <div class="flex items-center justify-between gap-3 flex-wrap">
    <h1 class="text-xl font-semibold tracking-tight">{t.overview.title}</h1>
    <div class="flex items-center gap-2 text-xs tabular-nums" style="color: var(--tm-text-secondary);">
      <span class="inline-flex items-center gap-1">
        <Icon name="upload" size={13} class="text-sky-600 dark:text-sky-400" />
        <span>{formatSpeed(dashboard.uploadSpeedBps)}</span>
      </span>
      <span class="opacity-40">•</span>
      <span class="inline-flex items-center gap-1">
        <Icon name="download" size={13} class="text-emerald-600 dark:text-emerald-400" />
        <span>{formatSpeed(dashboard.downloadSpeedBps)}</span>
      </span>
    </div>
  </div>

  <!-- FloodWait Banner -->
  {#if dashboard.floodWait && dashboard.floodWait.secondsRemaining > 0}
    <div
      class="rounded-xl border border-amber-300 bg-amber-50 px-4 py-3 flex items-center gap-3 dark:border-amber-800/80 dark:bg-amber-950/50"
      role="status"
    >
      <Icon name="warning" size={18} class="text-amber-600 dark:text-amber-400" />
      <div class="min-w-0">
        <div class="text-[13px] font-semibold text-amber-950 dark:text-amber-200">
          {t.overview.floodWaitTitle}
        </div>
        <div class="text-xs tabular-nums text-amber-800 dark:text-amber-300">
          {fmt(t.overview.floodWaitBody, { secs: dashboard.floodWait.secondsRemaining })}
        </div>
      </div>
    </div>
  {/if}

  <!-- Sync Root Hero Status Card -->
  <section class="tm-surface rounded-2xl p-5 space-y-4">
    <div class="flex items-start justify-between gap-4 flex-wrap">
      <div class="flex items-start gap-3 min-w-0">
        <div
          class="w-10 h-10 rounded-xl flex items-center justify-center shrink-0 {dashboard.syncPaused
            ? 'bg-amber-500/12 text-amber-600 dark:text-amber-400'
            : dashboard.syncRootMounted
              ? 'bg-sky-500/12 text-sky-600 dark:text-sky-400'
              : 'bg-rose-500/12 text-rose-600 dark:text-rose-400'}"
        >
          <Icon name="hardDrive" size={20} />
        </div>
        <div class="min-w-0">
          <div class="flex items-center gap-2 flex-wrap">
            <span class="text-[15px] font-semibold truncate">{dashboard.syncRoot}</span>
            <span
              class="inline-flex items-center gap-1 rounded-full px-2 py-0.5 text-[11px] font-medium {dashboard.syncRootMounted
                ? 'bg-emerald-500/12 text-emerald-700 dark:text-emerald-300 border border-emerald-500/25'
                : 'bg-rose-500/12 text-rose-700 dark:text-rose-300 border border-rose-500/25'}"
            >
              <span
                class="w-1.5 h-1.5 rounded-full {dashboard.syncRootMounted ? 'bg-emerald-500' : 'bg-rose-500'}"
              ></span>
              {dashboard.syncRootMounted ? t.overview.mounted : t.overview.unmounted}
            </span>
            <span
              class="rounded-full px-2 py-0.5 text-[11px] font-medium {dashboard.syncPaused
                ? 'bg-amber-500/12 text-amber-700 dark:text-amber-300 border border-amber-500/25'
                : 'bg-sky-500/12 text-sky-700 dark:text-sky-300 border border-sky-500/25'}"
            >
              {dashboard.syncPaused ? t.overview.syncPaused : t.overview.syncActive}
            </span>
          </div>
          <p class="mt-0.5 text-xs truncate" style="color: var(--tm-text-muted);">
            {dashboard.dataDir}
          </p>
        </div>
      </div>

      <div class="flex items-center gap-2 flex-wrap">
        <button type="button" class="tm-btn tm-btn-primary" onclick={handleOpenFolder}>
          <Icon name="folder" size={14} />
          <span>{t.overview.openFolder}</span>
        </button>
        <button
          type="button"
          class="tm-btn tm-btn-secondary"
          disabled={busyPause}
          onclick={handleTogglePause}
        >
          <Icon name={dashboard.syncPaused ? 'play' : 'pause'} size={14} />
          <span>{dashboard.syncPaused ? t.overview.resumeSync : t.overview.pauseSync}</span>
        </button>
        <button
          type="button"
          class="tm-btn tm-btn-secondary"
          disabled={busySync}
          onclick={handleSyncNow}
        >
          <Icon name="refresh" size={14} class={busySync ? 'animate-spin' : ''} />
          <span>{t.overview.syncNow}</span>
        </button>
      </div>
    </div>

    <div class="grid grid-cols-2 sm:grid-cols-4 gap-3 pt-3 border-t">
      <div>
        <div class="text-xs" style="color: var(--tm-text-muted);">{t.overview.statsFiles}</div>
        <div class="text-[17px] font-semibold tabular-nums mt-0.5">
          {dashboard.totalFiles.toLocaleString()}
        </div>
      </div>
      <div>
        <div class="text-xs" style="color: var(--tm-text-muted);">{t.overview.statsFolders}</div>
        <div class="text-[17px] font-semibold tabular-nums mt-0.5">
          {dashboard.totalDirs.toLocaleString()}
        </div>
      </div>
      <div>
        <div class="text-xs" style="color: var(--tm-text-muted);">{t.overview.statsCloudSize}</div>
        <div class="text-[17px] font-semibold tabular-nums mt-0.5">
          {formatBytes(dashboard.logicalBytes)}
        </div>
      </div>
      <div>
        <div class="text-xs" style="color: var(--tm-text-muted);">{t.overview.statsAccounts}</div>
        <div class="text-[17px] font-semibold tabular-nums mt-0.5">
          {dashboard.connectedAccounts}/{dashboard.totalAccounts}
        </div>
      </div>
    </div>
  </section>

  <!-- Local Cache Usage Bar -->
  <section class="tm-surface rounded-2xl p-5 space-y-3">
    <div class="flex items-center justify-between gap-3 flex-wrap">
      <div>
        <h2 class="text-[14px] font-semibold">{t.overview.cacheTitle}</h2>
        <div class="text-xs tabular-nums mt-0.5" style="color: var(--tm-text-muted);">
          {formatBytes(dashboard.cache.totalOnDiskBytes)} / {formatBytes(dashboard.cache.limitBytes)}
          ({usedPct}%)
        </div>
      </div>
      <button
        type="button"
        class="tm-btn tm-btn-secondary"
        disabled={dashboard.cache.hydratedUnpinnedBytes <= 0 || busyFree}
        onclick={() => (confirmFreeOpen = true)}
      >
        <Icon name="cloud" size={14} />
        <span>{t.overview.freeSpace}</span>
      </button>
    </div>

    <div
      class="h-2.5 w-full rounded-full overflow-hidden flex"
      style="background-color: var(--tm-bg-subtle);"
    >
      <div
        class="h-full bg-emerald-500 transition-[width] duration-200"
        style="width: {pinnedPct}%"
        title="{t.overview.cachePinned}: {formatBytes(dashboard.cache.pinnedBytes)}"
      ></div>
      <div
        class="h-full bg-sky-500 transition-[width] duration-200"
        style="width: {unpinnedPct}%"
        title="{t.overview.cacheCached}: {formatBytes(dashboard.cache.hydratedUnpinnedBytes)}"
      ></div>
    </div>

    <div class="flex items-center justify-between gap-4 flex-wrap text-xs tabular-nums" style="color: var(--tm-text-secondary);">
      <div class="flex items-center gap-4 flex-wrap">
        <span class="inline-flex items-center gap-1.5">
          <span class="w-2.5 h-2.5 rounded-sm bg-emerald-500"></span>
          <span>{t.overview.cachePinned}: <strong>{formatBytes(dashboard.cache.pinnedBytes)}</strong></span>
        </span>
        <span class="inline-flex items-center gap-1.5">
          <span class="w-2.5 h-2.5 rounded-sm bg-sky-500"></span>
          <span>{t.overview.cacheCached}: <strong>{formatBytes(dashboard.cache.hydratedUnpinnedBytes)}</strong></span>
        </span>
      </div>
      <div class="flex items-center gap-3" style="color: var(--tm-text-muted);">
        <span>{fmt(t.overview.cacheCloudOnly, { count: dashboard.cache.cloudOnlyFiles })}</span>
        <span>{fmt(t.overview.cacheCachedCount, { count: dashboard.cache.cachedFiles })}</span>
        <span>{fmt(t.overview.cachePinnedCount, { count: dashboard.cache.pinnedFiles })}</span>
      </div>
    </div>
  </section>

  <!-- Active Transfers -->
  <section class="tm-surface rounded-2xl p-5 space-y-3">
    <div class="flex items-center justify-between gap-2">
      <h2 class="text-[14px] font-semibold">{t.overview.transfersTitle}</h2>
      <span class="text-xs tabular-nums" style="color: var(--tm-text-muted);">
        {displayTransfers.length}
      </span>
    </div>

    {#if displayTransfers.length === 0}
      <div class="tm-subtle rounded-xl px-4 py-5 text-center text-xs" style="color: var(--tm-text-muted);">
        {t.overview.noTransfers}
      </div>
    {:else}
      <div class="space-y-2.5">
        {#each displayTransfers as tx (tx.id)}
          <div class="tm-subtle rounded-xl px-3.5 py-2.5 space-y-1.5">
            <div class="flex items-center justify-between gap-3">
              <div class="flex items-center gap-2 min-w-0">
                <div
                  class="w-6 h-6 rounded-md flex items-center justify-center shrink-0 {tx.direction === 'upload'
                    ? 'bg-sky-500/15 text-sky-600 dark:text-sky-400'
                    : tx.direction === 'download'
                      ? 'bg-emerald-500/15 text-emerald-600 dark:text-emerald-400'
                      : 'bg-slate-500/15 text-slate-600 dark:text-slate-300'}"
                >
                  <Icon
                    name={tx.direction === 'upload'
                      ? 'upload'
                      : tx.direction === 'download'
                        ? 'download'
                        : tx.direction === 'mirror'
                          ? 'swap'
                          : 'refresh'}
                    size={13}
                  />
                </div>
                <span class="text-[13px] font-medium truncate">{tx.name}</span>
                <span class="text-[11px] shrink-0" style="color: var(--tm-text-muted);">
                  {directionLabel(tx.direction)}
                </span>
              </div>
              <div class="flex items-center gap-2 text-xs tabular-nums shrink-0" style="color: var(--tm-text-secondary);">
                <span>{formatSpeed(tx.speedBps)}</span>
                {#if tx.etaSecs != null && tx.etaSecs > 0}
                  <span style="color: var(--tm-text-muted);">
                    {fmt(t.overview.etaSecs, { eta: formatDuration(tx.etaSecs) })}
                  </span>
                {/if}
              </div>
            </div>

            <div class="h-1.5 w-full rounded-full overflow-hidden bg-slate-200 dark:bg-slate-800">
              <div
                class="h-full transition-[width] duration-150 {tx.status === 'failed'
                  ? 'bg-rose-500'
                  : tx.direction === 'download'
                    ? 'bg-emerald-500'
                    : 'bg-sky-500'}"
                style="width: {transferPct(tx)}%"
              ></div>
            </div>

            <div class="flex items-center justify-between text-[11px] tabular-nums" style="color: var(--tm-text-muted);">
              <span>{formatBytes(tx.bytesDone)} / {formatBytes(tx.bytesTotal)}</span>
              <span>{tx.error ? tx.error : `${Math.round(transferPct(tx))}%`}</span>
            </div>
          </div>
        {/each}
      </div>
    {/if}
  </section>

  <!-- Two-column bottom grid: Multi-Device Sync & Conflicts + Recent Activity -->
  <div class="grid grid-cols-1 lg:grid-cols-2 gap-4">
    <!-- Multi-Device Sync & Conflicts -->
    <section class="tm-surface rounded-2xl p-5 space-y-3 flex flex-col">
      <div class="flex items-center justify-between gap-2">
        <h2 class="text-[14px] font-semibold">{t.overview.multiDeviceTitle}</h2>
        <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
          {dashboard.syncStatus.deviceName}
        </span>
      </div>

      <div class="grid grid-cols-2 gap-2.5 text-xs">
        <div class="tm-subtle rounded-lg px-3 py-2">
          <div style="color: var(--tm-text-muted);">{t.overview.watermarkLabel}</div>
          <div class="font-semibold tabular-nums mt-0.5">#{dashboard.syncStatus.lastWatermarkMsgId}</div>
        </div>
        <div class="tm-subtle rounded-lg px-3 py-2">
          <div style="color: var(--tm-text-muted);">{t.overview.outboxLabel}</div>
          <div class="font-semibold tabular-nums mt-0.5">{dashboard.syncStatus.pendingOutboxOps}</div>
        </div>
        <div class="tm-subtle rounded-lg px-3 py-2">
          <div style="color: var(--tm-text-muted);">{t.overview.lastSyncLabel}</div>
          <div class="font-medium mt-0.5">
            {formatRelativeTime(dashboard.syncStatus.lastSyncAt, lang)}
          </div>
        </div>
        <div class="tm-subtle rounded-lg px-3 py-2">
          <div style="color: var(--tm-text-muted);">{t.overview.lastSnapshotLabel}</div>
          <div class="font-medium mt-0.5">
            {formatRelativeTime(dashboard.syncStatus.lastSnapshotAt, lang)}
          </div>
        </div>
      </div>

      <div class="pt-1 space-y-2">
        <div class="flex items-center justify-between text-xs font-medium" style="color: var(--tm-text-secondary);">
          <span>{t.overview.conflictsTitle}</span>
          <span class="tabular-nums">{unresolvedConflicts.length}</span>
        </div>

        {#if unresolvedConflicts.length === 0}
          <div class="text-xs py-2" style="color: var(--tm-text-muted);">
            {t.overview.noConflicts}
          </div>
        {:else}
          <div class="space-y-2">
            {#each unresolvedConflicts as cf (cf.conflictId)}
              <div class="rounded-xl border border-amber-400/50 bg-amber-50/70 dark:bg-amber-950/30 p-3 space-y-2">
                <div class="flex items-start justify-between gap-2">
                  <div class="min-w-0">
                    <div class="text-[13px] font-medium truncate">{cf.fileName}</div>
                    <div class="text-[11px]" style="color: var(--tm-text-muted);">
                      {fmt(t.overview.remoteDevice, { device: cf.remoteDeviceName })} •
                      {formatRelativeTime(cf.detectedAt, lang)}
                    </div>
                  </div>
                  <Icon name="warning" size={14} class="text-amber-600 dark:text-amber-400 mt-0.5" />
                </div>
                <div class="flex items-center gap-1.5 flex-wrap">
                  <button
                    type="button"
                    class="tm-btn tm-btn-secondary !py-1 !px-2 text-[11px]"
                    disabled={resolvingId === cf.conflictId}
                    onclick={() => handleResolveConflict(cf.conflictId, 'kept_both')}
                  >
                    {t.overview.keepBoth}
                  </button>
                  <button
                    type="button"
                    class="tm-btn tm-btn-ghost !py-1 !px-2 text-[11px]"
                    disabled={resolvingId === cf.conflictId}
                    onclick={() => handleResolveConflict(cf.conflictId, 'kept_local')}
                  >
                    {t.overview.keepLocal}
                  </button>
                  <button
                    type="button"
                    class="tm-btn tm-btn-ghost !py-1 !px-2 text-[11px]"
                    disabled={resolvingId === cf.conflictId}
                    onclick={() => handleResolveConflict(cf.conflictId, 'kept_remote')}
                  >
                    {t.overview.keepRemote}
                  </button>
                </div>
              </div>
            {/each}
          </div>
        {/if}
      </div>
    </section>

    <!-- Recent Activity (RAM-only) -->
    <section class="tm-surface rounded-2xl p-5 space-y-3 flex flex-col">
      <div class="flex items-center justify-between gap-2">
        <div>
          <h2 class="text-[14px] font-semibold">{t.overview.activityTitle}</h2>
          <p class="text-[11px]" style="color: var(--tm-text-muted);">{t.overview.activitySubtitle}</p>
        </div>
        {#if dashboard.recentActivity.length > 0}
          <button type="button" class="tm-btn tm-btn-ghost !py-1 !px-2 text-xs" onclick={handleClearActivity}>
            {t.overview.clearActivity}
          </button>
        {/if}
      </div>

      {#if dashboard.recentActivity.length === 0}
        <div class="flex-1 flex items-center justify-center text-xs py-6" style="color: var(--tm-text-muted);">
          {t.overview.noActivity}
        </div>
      {:else}
        <div class="divide-y max-h-[260px] overflow-y-auto pr-1">
          {#each dashboard.recentActivity as item (item.id)}
            <div class="flex items-start gap-2.5 py-2.5 first:pt-0 last:pb-0">
              <div
                class="w-6 h-6 rounded-md flex items-center justify-center shrink-0 mt-0.5 {item.kind === 'error'
                  ? 'bg-rose-500/12 text-rose-600 dark:text-rose-400'
                  : item.kind === 'conflict'
                    ? 'bg-amber-500/12 text-amber-600 dark:text-amber-400'
                    : item.kind === 'upload'
                      ? 'bg-sky-500/12 text-sky-600 dark:text-sky-400'
                      : 'bg-slate-500/10 text-slate-600 dark:text-slate-300'}"
              >
                <Icon name={activityIcon(item.kind)} size={13} />
              </div>
              <div class="min-w-0 flex-1">
                <div class="text-[13px] font-medium truncate">{item.title}</div>
                {#if item.detail}
                  <div class="text-xs truncate" style="color: var(--tm-text-muted);">{item.detail}</div>
                {/if}
              </div>
              <span class="text-[11px] tabular-nums shrink-0 mt-0.5" style="color: var(--tm-text-muted);">
                {formatRelativeTime(item.timestamp, lang)}
              </span>
            </div>
          {/each}
        </div>
      {/if}
    </section>
  </div>
</div>

<Modal
  open={confirmFreeOpen}
  title={t.overview.freeConfirmTitle}
  closeLabel={t.common.close}
  onClose={() => (confirmFreeOpen = false)}
  maxWidth="max-w-md"
>
  <p class="text-[13px] leading-relaxed" style="color: var(--tm-text-secondary);">
    {t.overview.freeConfirmBody}
  </p>
  {#snippet footer()}
    <button type="button" class="tm-btn tm-btn-secondary" onclick={() => (confirmFreeOpen = false)}>
      {t.common.cancel}
    </button>
    <button
      type="button"
      class="tm-btn tm-btn-primary"
      disabled={busyFree}
      onclick={handleFreeCache}
    >
      {t.overview.freeSpace}
    </button>
  {/snippet}
</Modal>
