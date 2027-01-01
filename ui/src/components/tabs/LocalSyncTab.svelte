<script lang="ts">
  import { onMount } from 'svelte';
  import { extractErrorMessage, fmt, formatRelativeTime, getDictionary } from '../../lib/i18n';
  import {
    addLocalSyncPair,
    getDefaultIgnorePatterns,
    listLocalSyncPairs,
    pickFolder,
    removeLocalSyncPair,
    resetDefaultIgnorePatterns,
    saveGlobalIgnorePatterns,
    triggerLocalSyncPair,
    updateLocalSyncPair,
  } from '../../lib/ipc';
  import { pushToast } from '../../lib/ui.svelte';
  import type { Language, SyncFolderMode, SyncFolderPair } from '../../lib/types';
  import Icon from '../Icon.svelte';
  import Modal from '../Modal.svelte';

  let {
    lang,
    deviceName,
    unresolvedConflictCount = 0,
    onOpenOverview,
  }: {
    lang: Language;
    deviceName: string;
    unresolvedConflictCount?: number;
    onOpenOverview?: () => void;
  } = $props();

  const t = $derived(getDictionary(lang));

  let pairs = $state<SyncFolderPair[]>([]);
  let loading = $state(false);
  let busyPairId = $state<string | null>(null);
  let pairToRemove = $state<SyncFolderPair | null>(null);

  // Add Pair modal
  let addOpen = $state(false);
  let newLabel = $state('');
  let newLocalPath = $state('');
  let newRemotePath = $state('');
  let newMode = $state<SyncFolderMode>('backup_one_way');
  let addError = $state<string | null>(null);
  let adding = $state(false);

  // Ignore patterns editor
  let ignoreText = $state('');
  let savingIgnore = $state(false);

  onMount(async () => {
    await Promise.all([loadPairs(), loadIgnoreDefaults()]);
  });

  async function loadPairs() {
    loading = true;
    try {
      pairs = await listLocalSyncPairs();
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      loading = false;
    }
  }

  async function loadIgnoreDefaults() {
    try {
      const patterns = await getDefaultIgnorePatterns();
      ignoreText = patterns.join('\n');
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    }
  }

  function sanitizeRemoteSegment(raw: string): string {
    const cleaned = raw
      .replace(/[\\/:*?"<>|]+/g, '-')
      .replace(/^-+|-+$/g, '')
      .trim();
    return cleaned || 'Folder';
  }

  function defaultLabelFromPath(localPath: string): string {
    const rawSeg = localPath.replace(/[\\/]+$/, '').split(/[\\/]/).pop() || 'Folder';
    return sanitizeRemoteSegment(rawSeg);
  }

  async function handlePickLocalFolder() {
    const picked = await pickFolder({
      title: t.localSync.localPathField,
      defaultPath: newLocalPath || undefined,
    });
    if (!picked) return;
    newLocalPath = picked;
    const safeName = defaultLabelFromPath(picked);
    if (!newLabel.trim()) newLabel = safeName;
    if (!newRemotePath.trim()) {
      const safeDevice = sanitizeRemoteSegment(deviceName || 'Windows-PC');
      newRemotePath = `/Computers/${safeDevice}/${safeName}`;
    }
  }

  async function handleAddPair() {
    addError = null;
    if (!newLocalPath.trim()) {
      addError = t.localSync.missingPath;
      return;
    }
    const safeBase = defaultLabelFromPath(newLocalPath);
    const label = newLabel.trim() || safeBase;
    const safeRemoteSeg = sanitizeRemoteSegment(label);
    const safeDevice = sanitizeRemoteSegment(deviceName || 'Windows-PC');
    const remoteDisplayPath =
      newRemotePath.trim() || `/Computers/${safeDevice}/${safeRemoteSeg}`;
    adding = true;
    try {
      await addLocalSyncPair({
        label,
        localPath: newLocalPath.trim(),
        remoteDisplayPath,
        mode: newMode,
        ignorePatterns: [],
      });
      addOpen = false;
      newLabel = '';
      newLocalPath = '';
      newRemotePath = '';
      newMode = 'backup_one_way';
      pushToast(fmt(t.localSync.pairAdded, { label }), 'success');
      await loadPairs();
    } catch (err) {
      addError = extractErrorMessage(err);
    } finally {
      adding = false;
    }
  }

  async function handleToggleEnabled(pair: SyncFolderPair) {
    busyPairId = pair.pairId;
    try {
      const updated = await updateLocalSyncPair({ ...pair, enabled: !pair.enabled });
      pairs = pairs.map((p) => (p.pairId === updated.pairId ? updated : p));
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyPairId = null;
    }
  }

  async function handleSyncPairNow(pair: SyncFolderPair) {
    busyPairId = pair.pairId;
    try {
      await triggerLocalSyncPair(pair.pairId);
      pushToast(fmt(t.localSync.pairSynced, { label: pair.label }), 'info');
      await loadPairs();
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyPairId = null;
    }
  }

  async function handleConfirmRemove() {
    if (!pairToRemove) return;
    const target = pairToRemove;
    busyPairId = target.pairId;
    try {
      await removeLocalSyncPair(target.pairId);
      pairToRemove = null;
      pushToast(fmt(t.localSync.pairRemoved, { label: target.label }), 'success');
      await loadPairs();
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyPairId = null;
    }
  }

  async function handleSaveIgnore() {
    savingIgnore = true;
    try {
      const lines = ignoreText
        .split(/\r?\n/)
        .map((l) => l.trim())
        .filter((l) => l.length > 0);
      const saved = await saveGlobalIgnorePatterns(lines);
      ignoreText = saved.join('\n');
      pushToast(t.localSync.ignoreSaved, 'success');
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      savingIgnore = false;
    }
  }

  async function handleResetIgnore() {
    savingIgnore = true;
    try {
      const defaults = await resetDefaultIgnorePatterns();
      ignoreText = defaults.join('\n');
      pushToast(t.localSync.ignoreReset, 'info');
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      savingIgnore = false;
    }
  }
</script>

<div class="space-y-4 tm-fade-in">
  <div class="flex items-start justify-between gap-3 flex-wrap">
    <div>
      <h1 class="text-xl font-semibold tracking-tight">{t.localSync.title}</h1>
      <p class="text-xs mt-0.5" style="color: var(--tm-text-muted);">{t.localSync.subtitle}</p>
    </div>
    <button
      type="button"
      class="tm-btn tm-btn-primary"
      onclick={() => {
        addError = null;
        addOpen = true;
      }}
    >
      <Icon name="plus" size={14} />
      <span>{t.localSync.addPair}</span>
    </button>
  </div>

  {#if unresolvedConflictCount > 0}
    <div
      class="rounded-xl border border-amber-400/50 bg-amber-50/75 dark:bg-amber-950/35 px-4 py-2.5 flex items-center justify-between gap-3 flex-wrap text-xs text-amber-900 dark:text-amber-200"
    >
      <div class="flex items-center gap-2 min-w-0">
        <Icon name="warning" size={14} class="shrink-0 text-amber-600 dark:text-amber-400" />
        <span>
          {fmt(t.localSync.unresolvedConflictsBanner, { count: unresolvedConflictCount })}
        </span>
      </div>
      {#if onOpenOverview}
        <button
          type="button"
          class="tm-btn tm-btn-secondary !py-1 !px-2.5 text-xs shrink-0"
          onclick={onOpenOverview}
        >
          {t.localSync.viewConflicts}
        </button>
      {/if}
    </div>
  {/if}

  <!-- Pair Cards -->
  {#if loading}
    <div class="tm-surface rounded-2xl p-8 text-center text-xs" style="color: var(--tm-text-muted);">
      {t.common.loading}
    </div>
  {:else if pairs.length === 0}
    <div class="tm-surface rounded-2xl p-10 text-center space-y-2">
      <Icon name="folderSync" size={26} class="mx-auto opacity-45" />
      <div class="text-sm font-medium">{t.localSync.noPairs}</div>
      <p class="text-xs max-w-md mx-auto" style="color: var(--tm-text-muted);">
        {t.localSync.noPairsHint}
      </p>
    </div>
  {:else}
    <div class="space-y-3">
      {#each pairs as pair (pair.pairId)}
        <article class="tm-surface rounded-2xl p-4 space-y-3">
          <div class="flex items-start justify-between gap-3 flex-wrap">
            <div class="flex items-start gap-3 min-w-0">
              <div
                class="w-9 h-9 rounded-xl flex items-center justify-center shrink-0 {pair.enabled
                  ? 'bg-sky-500/12 text-sky-600 dark:text-sky-400'
                  : 'bg-slate-500/10 text-slate-500'}"
              >
                <Icon name="folder" size={18} />
              </div>
              <div class="min-w-0">
                <div class="flex items-center gap-2 flex-wrap">
                  <span class="text-[14px] font-semibold">{pair.label}</span>
                  <span
                    class="rounded-full px-2 py-0.5 text-[11px] font-medium {pair.mode === 'bidirectional'
                      ? 'bg-sky-500/12 text-sky-700 dark:text-sky-300 border border-sky-500/25'
                      : 'bg-emerald-500/12 text-emerald-700 dark:text-emerald-300 border border-emerald-500/25'}"
                  >
                    {pair.mode === 'bidirectional' ? t.localSync.modeTwoWay : t.localSync.modeOneWay}
                  </span>
                </div>
                <div
                  class="mt-1 text-xs flex items-center gap-1.5 flex-wrap break-all"
                  style="color: var(--tm-text-secondary);"
                >
                  <span>{pair.localPath}</span>
                  <Icon name="swap" size={12} class="opacity-60" />
                  <span style="color: var(--tm-text-muted);">{pair.remoteDisplayPath}</span>
                </div>
              </div>
            </div>

            <div class="flex items-center gap-2 shrink-0">
              <!-- Toggle switch -->
              <button
                type="button"
                role="switch"
                aria-checked={pair.enabled}
                aria-label={pair.enabled ? t.common.enabled : t.common.disabled}
                disabled={busyPairId === pair.pairId}
                onclick={() => handleToggleEnabled(pair)}
                class="relative w-10 h-5.5 rounded-full transition-colors cursor-pointer {pair.enabled
                  ? 'bg-sky-500'
                  : 'bg-slate-300 dark:bg-slate-700'}"
              >
                <span
                  class="absolute top-0.5 left-0.5 w-4.5 h-4.5 rounded-full bg-white shadow-xs transition-transform {pair.enabled
                    ? 'translate-x-4.5'
                    : 'translate-x-0'}"
                ></span>
              </button>

              <button
                type="button"
                class="tm-btn tm-btn-secondary !py-1.5 !px-2.5 text-xs"
                disabled={busyPairId === pair.pairId || !pair.enabled}
                onclick={() => handleSyncPairNow(pair)}
              >
                <Icon name="refresh" size={13} />
                <span>{t.localSync.syncNow}</span>
              </button>
              <button
                type="button"
                class="tm-btn tm-btn-danger-soft !py-1.5 !px-2 text-xs"
                aria-label={t.common.remove}
                disabled={busyPairId === pair.pairId}
                onclick={() => (pairToRemove = pair)}
              >
                <Icon name="trash" size={13} />
              </button>
            </div>
          </div>

          <div class="flex items-center justify-between gap-2 text-xs pt-2 border-t" style="color: var(--tm-text-muted);">
            <span>
              {t.localSync.lastScan}: {formatRelativeTime(pair.lastScanAt, lang)}
            </span>
            {#if pair.lastError}
              <span class="text-rose-600 dark:text-rose-400 truncate max-w-md">{pair.lastError}</span>
            {/if}
          </div>
        </article>
      {/each}
    </div>
  {/if}

  <!-- Ignore Patterns Editor -->
  <section class="tm-surface rounded-2xl p-5 space-y-3">
    <div class="flex items-start justify-between gap-3 flex-wrap">
      <div>
        <h2 class="text-[14px] font-semibold">{t.localSync.ignoreTitle}</h2>
        <p class="text-xs mt-0.5" style="color: var(--tm-text-muted);">{t.localSync.ignoreDesc}</p>
      </div>
      <div class="flex items-center gap-2">
        <button
          type="button"
          class="tm-btn tm-btn-secondary !py-1.5 !px-2.5 text-xs"
          disabled={savingIgnore}
          onclick={handleResetIgnore}
        >
          {t.localSync.resetDefaults}
        </button>
        <button
          type="button"
          class="tm-btn tm-btn-primary !py-1.5 !px-3 text-xs"
          disabled={savingIgnore}
          onclick={handleSaveIgnore}
        >
          {t.localSync.saveIgnore}
        </button>
      </div>
    </div>

    <textarea
      rows="6"
      class="tm-input font-mono text-xs leading-relaxed resize-y"
      bind:value={ignoreText}
    ></textarea>
  </section>
</div>

<!-- Add Pair Modal -->
<Modal
  open={addOpen}
  title={t.localSync.modalTitle}
  closeLabel={t.common.close}
  onClose={() => (addOpen = false)}
  maxWidth="max-w-lg"
>
  <div class="space-y-4">
    <label class="block space-y-1">
      <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
        {t.localSync.localPathField}
      </span>
      <div class="flex gap-2">
        <input class="tm-input text-[13px]" bind:value={newLocalPath} placeholder="C:\Users\..." />
        <button type="button" class="tm-btn tm-btn-secondary" onclick={handlePickLocalFolder}>
          <Icon name="folder" size={14} />
          <span>{t.common.browse}</span>
        </button>
      </div>
    </label>

    <div class="grid grid-cols-1 sm:grid-cols-2 gap-3">
      <label class="block space-y-1">
        <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
          {t.localSync.labelField}
        </span>
        <input
          class="tm-input text-[13px]"
          bind:value={newLabel}
          placeholder={t.localSync.labelPlaceholder}
        />
      </label>
      <label class="block space-y-1">
        <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
          {t.localSync.remotePathField}
        </span>
        <input
          class="tm-input text-[13px]"
          bind:value={newRemotePath}
          placeholder="/Computers/{deviceName}/Documents"
        />
      </label>
    </div>

    <div class="space-y-1.5">
      <div class="text-xs font-medium" style="color: var(--tm-text-secondary);">
        {t.localSync.modeField}
      </div>
      <div class="grid grid-cols-1 sm:grid-cols-2 gap-2.5">
        <button
          type="button"
          onclick={() => (newMode = 'backup_one_way')}
          class="text-left rounded-xl border p-3 cursor-pointer transition-colors {newMode === 'backup_one_way'
            ? 'border-sky-500 bg-sky-500/8 dark:bg-sky-500/12'
            : 'hover:bg-slate-500/5'}"
        >
          <div class="text-[13px] font-semibold">{t.localSync.modeOneWay}</div>
          <div class="text-xs mt-0.5" style="color: var(--tm-text-muted);">
            {t.localSync.modeOneWayDesc}
          </div>
        </button>
        <button
          type="button"
          onclick={() => (newMode = 'bidirectional')}
          class="text-left rounded-xl border p-3 cursor-pointer transition-colors {newMode === 'bidirectional'
            ? 'border-sky-500 bg-sky-500/8 dark:bg-sky-500/12'
            : 'hover:bg-slate-500/5'}"
        >
          <div class="text-[13px] font-semibold">{t.localSync.modeTwoWay}</div>
          <div class="text-xs mt-0.5" style="color: var(--tm-text-muted);">
            {t.localSync.modeTwoWayDesc}
          </div>
        </button>
      </div>
    </div>

    {#if addError}
      <div class="rounded-lg border border-rose-300/70 bg-rose-50 px-3 py-2 text-xs text-rose-800 dark:border-rose-800 dark:bg-rose-950/60 dark:text-rose-200 flex items-start gap-2">
        <Icon name="error" size={14} class="mt-0.5" />
        <span>{addError}</span>
      </div>
    {/if}
  </div>

  {#snippet footer()}
    <button type="button" class="tm-btn tm-btn-secondary" onclick={() => (addOpen = false)}>
      {t.common.cancel}
    </button>
    <button
      type="button"
      class="tm-btn tm-btn-primary"
      disabled={adding}
      onclick={handleAddPair}
    >
      {t.localSync.savePair}
    </button>
  {/snippet}
</Modal>

<!-- Remove Pair Confirm -->
<Modal
  open={pairToRemove !== null}
  title={t.localSync.removePairTitle}
  closeLabel={t.common.close}
  onClose={() => (pairToRemove = null)}
  maxWidth="max-w-md"
>
  <p class="text-[13px] leading-relaxed" style="color: var(--tm-text-secondary);">
    {fmt(t.localSync.removePairBody, { label: pairToRemove?.label ?? '' })}
  </p>
  {#snippet footer()}
    <button type="button" class="tm-btn tm-btn-secondary" onclick={() => (pairToRemove = null)}>
      {t.common.cancel}
    </button>
    <button
      type="button"
      class="tm-btn tm-btn-danger"
      disabled={busyPairId !== null}
      onclick={handleConfirmRemove}
    >
      {t.common.remove}
    </button>
  {/snippet}
</Modal>
