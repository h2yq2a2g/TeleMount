<script lang="ts">
  import { onDestroy, onMount } from 'svelte';
  import {
    extractErrorMessage,
    fmt,
    formatBytes,
    formatDaysLeft,
    formatTimestamp,
    getDictionary,
  } from '../../lib/i18n';
  import {
    deleteTrashItem,
    emptyTrash,
    listFileVersions,
    listTrash,
    pickFile,
    pickSavePath,
    resolveNodeByLocalPath,
    restoreFileVersion,
    restoreTrashItem,
    saveVersionCopy,
    searchVaultFiles,
  } from '../../lib/ipc';
  import { pushToast } from '../../lib/ui.svelte';
  import type { Language, TrashEntry, VaultFileEntry, VersionEntry } from '../../lib/types';
  import Icon from '../Icon.svelte';
  import Modal from '../Modal.svelte';

  let {
    lang,
    syncRoot,
    onTrashCountChange,
  }: {
    lang: Language;
    syncRoot: string;
    onTrashCountChange: (count: number) => void;
  } = $props();

  const t = $derived(getDictionary(lang));

  let subTab = $state<'versions' | 'trash'>('versions');

  // File Versions state
  let fileQuery = $state('');
  let files = $state<VaultFileEntry[]>([]);
  let selectedFile = $state<VaultFileEntry | null>(null);
  let versions = $state<VersionEntry[]>([]);
  let loadingFiles = $state(false);
  let loadingVersions = $state(false);
  let versionToRestore = $state<VersionEntry | null>(null);
  let busyRestore = $state(false);

  // Trash state
  let trashQuery = $state('');
  let trashItems = $state<TrashEntry[]>([]);
  let totalTrashCount = $state(0);
  let loadingTrash = $state(false);
  let trashToDelete = $state<TrashEntry | null>(null);
  let confirmEmptyOpen = $state(false);
  let busyTrash = $state(false);

  let searchTimer: number | null = null;
  let trashTimer: number | null = null;
  let destroyed = false;
  let filesReqId = 0;
  let versionsReqId = 0;
  let trashReqId = 0;
  let totalTrashReqId = 0;

  onMount(async () => {
    await Promise.all([loadFiles(''), loadTrash('')]);
  });

  onDestroy(() => {
    destroyed = true;
    filesReqId += 1;
    versionsReqId += 1;
    trashReqId += 1;
    totalTrashReqId += 1;
    if (searchTimer !== null) window.clearTimeout(searchTimer);
    if (trashTimer !== null) window.clearTimeout(trashTimer);
  });

  async function loadFiles(query: string) {
    const reqId = ++filesReqId;
    loadingFiles = true;
    try {
      const list = await searchVaultFiles(query.trim(), 60);
      if (destroyed || reqId !== filesReqId) return;
      files = list;
      if (selectedFile) {
        const refreshed = list.find((f) => f.nodeId === selectedFile?.nodeId);
        if (refreshed) selectedFile = refreshed;
      } else if (list.length > 0) {
        await selectFile(list[0]);
      }
    } catch (err) {
      if (destroyed || reqId !== filesReqId) return;
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      if (!destroyed && reqId === filesReqId) loadingFiles = false;
    }
  }

  function onFileQueryInput(val: string) {
    fileQuery = val;
    if (searchTimer !== null) window.clearTimeout(searchTimer);
    searchTimer = window.setTimeout(() => void loadFiles(val), 180);
  }

  async function selectFile(file: VaultFileEntry) {
    const reqId = ++versionsReqId;
    selectedFile = file;
    loadingVersions = true;
    try {
      const list = await listFileVersions(file.nodeId);
      if (destroyed || reqId !== versionsReqId) return;
      versions = list;
    } catch (err) {
      if (destroyed || reqId !== versionsReqId) return;
      pushToast(extractErrorMessage(err), 'error');
      versions = [];
    } finally {
      if (!destroyed && reqId === versionsReqId) loadingVersions = false;
    }
  }

  async function handlePickFromSyncRoot() {
    try {
      const picked = await pickFile({
        title: t.versions.pickFromSyncRoot,
        defaultPath: syncRoot || undefined,
      });
      if (!picked) return;
      const entry = await resolveNodeByLocalPath(picked);
      if (!entry) {
        pushToast(t.versions.noFilesFound, 'warning');
        return;
      }
      if (!files.some((f) => f.nodeId === entry.nodeId)) {
        files = [entry, ...files];
      }
      await selectFile(entry);
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    }
  }

  async function handleRestoreVersion() {
    if (!selectedFile || !versionToRestore) return;
    const target = selectedFile;
    busyRestore = true;
    try {
      await restoreFileVersion(target.nodeId, versionToRestore.versionId);
      pushToast(fmt(t.versions.restoredToast, { name: target.name }), 'success');
      versionToRestore = null;
      await Promise.all([loadFiles(fileQuery), selectFile(target)]);
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyRestore = false;
    }
  }

  async function handleSaveCopy(ver: VersionEntry) {
    try {
      const dest = await pickSavePath({
        title: t.versions.saveCopy,
        defaultPath: ver.name,
      });
      if (!dest) return;
      await saveVersionCopy(ver.nodeId, ver.versionId, dest);
      pushToast(fmt(t.versions.savedCopyToast, { path: dest }), 'success');
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    }
  }

  async function refreshTotalTrashCount() {
    const reqId = ++totalTrashReqId;
    try {
      const all = await listTrash('');
      if (destroyed || reqId !== totalTrashReqId) return;
      totalTrashCount = all.length;
      onTrashCountChange(all.length);
    } catch {
      // keep existing count on transient failure
    }
  }

  async function loadTrash(query: string) {
    const reqId = ++trashReqId;
    const trimmed = query.trim();
    loadingTrash = true;
    try {
      const list = await listTrash(trimmed);
      if (destroyed || reqId !== trashReqId) return;
      trashItems = list;
      if (!trimmed) {
        totalTrashReqId += 1;
        totalTrashCount = list.length;
        onTrashCountChange(list.length);
      }
    } catch (err) {
      if (destroyed || reqId !== trashReqId) return;
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      if (!destroyed && reqId === trashReqId) loadingTrash = false;
    }
  }

  function onTrashQueryInput(val: string) {
    trashQuery = val;
    if (trashTimer !== null) window.clearTimeout(trashTimer);
    trashTimer = window.setTimeout(() => void loadTrash(val), 180);
  }

  async function handleRestoreTrash(item: TrashEntry) {
    busyTrash = true;
    try {
      await restoreTrashItem(item.nodeId);
      pushToast(fmt(t.versions.trashRestored, { name: item.name }), 'success');
      if (trashQuery.trim()) {
        await Promise.all([loadTrash(trashQuery), refreshTotalTrashCount()]);
      } else {
        await loadTrash('');
      }
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyTrash = false;
    }
  }

  async function handleDeleteTrashForever() {
    if (!trashToDelete) return;
    busyTrash = true;
    try {
      await deleteTrashItem(trashToDelete.nodeId);
      trashToDelete = null;
      if (trashQuery.trim()) {
        await Promise.all([loadTrash(trashQuery), refreshTotalTrashCount()]);
      } else {
        await loadTrash('');
      }
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyTrash = false;
    }
  }

  async function handleEmptyTrash() {
    busyTrash = true;
    try {
      const removed = await emptyTrash();
      confirmEmptyOpen = false;
      pushToast(fmt(t.versions.emptyTrashSuccess, { count: removed }), 'success');
      totalTrashCount = 0;
      onTrashCountChange(0);
      await loadTrash('');
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyTrash = false;
    }
  }
</script>

<div class="space-y-4 tm-fade-in">
  <div class="flex items-center justify-between gap-3 flex-wrap">
    <h1 class="text-xl font-semibold tracking-tight">{t.versions.title}</h1>

    <div
      class="inline-flex rounded-xl p-1 border"
      style="background-color: var(--tm-bg-subtle);"
      role="tablist"
    >
      <button
        type="button"
        role="tab"
        aria-selected={subTab === 'versions'}
        class="inline-flex items-center gap-1.5 rounded-lg px-3.5 py-1.5 text-[13px] font-medium cursor-pointer transition-colors {subTab === 'versions'
          ? 'bg-white text-slate-900 shadow-xs dark:bg-slate-800 dark:text-slate-100'
          : 'text-slate-600 dark:text-slate-400 hover:text-slate-900 dark:hover:text-slate-200'}"
        onclick={() => (subTab = 'versions')}
      >
        <Icon name="history" size={14} />
        <span>{t.versions.versionsTab}</span>
      </button>
      <button
        type="button"
        role="tab"
        aria-selected={subTab === 'trash'}
        class="inline-flex items-center gap-1.5 rounded-lg px-3.5 py-1.5 text-[13px] font-medium cursor-pointer transition-colors {subTab === 'trash'
          ? 'bg-white text-slate-900 shadow-xs dark:bg-slate-800 dark:text-slate-100'
          : 'text-slate-600 dark:text-slate-400 hover:text-slate-900 dark:hover:text-slate-200'}"
        onclick={() => {
          subTab = 'trash';
          void loadTrash(trashQuery);
        }}
      >
        <Icon name="trash" size={14} />
        <span>{t.versions.trashTab}</span>
        {#if totalTrashCount > 0}
          <span
            class="ml-0.5 rounded-full px-1.5 py-0 text-[11px] tabular-nums bg-slate-200/80 dark:bg-slate-700 text-slate-700 dark:text-slate-200"
          >
            {totalTrashCount}
          </span>
        {/if}
      </button>
    </div>
  </div>

  {#if subTab === 'versions'}
    <!-- Search bar + Pick file from Sync Root -->
    <div class="flex items-center gap-2 flex-wrap">
      <div class="relative flex-1 min-w-[220px]">
        <Icon
          name="search"
          size={15}
          class="absolute left-3 top-1/2 -translate-y-1/2 opacity-50 pointer-events-none"
        />
        <input
          class="tm-input !pl-9"
          type="search"
          placeholder={t.versions.searchFilesPlaceholder}
          value={fileQuery}
          oninput={(e) => onFileQueryInput(e.currentTarget.value)}
        />
      </div>
      <button type="button" class="tm-btn tm-btn-secondary" onclick={handlePickFromSyncRoot}>
        <Icon name="folder" size={14} />
        <span>{t.versions.pickFromSyncRoot}</span>
      </button>
    </div>

    <div class="grid grid-cols-1 lg:grid-cols-12 gap-4 items-start">
      <!-- File List -->
      <div class="lg:col-span-5 tm-surface rounded-2xl overflow-hidden">
        {#if loadingFiles}
          <div class="p-6 text-center text-xs" style="color: var(--tm-text-muted);">
            {t.common.loading}
          </div>
        {:else if files.length === 0}
          <div class="p-6 text-center text-xs" style="color: var(--tm-text-muted);">
            {t.versions.noFilesFound}
          </div>
        {:else}
          <div class="divide-y max-h-[460px] overflow-y-auto">
            {#each files as f (f.nodeId)}
              <button
                type="button"
                onclick={() => selectFile(f)}
                class="w-full text-left px-3.5 py-2.5 flex items-start gap-2.5 cursor-pointer transition-colors {selectedFile?.nodeId === f.nodeId
                  ? 'bg-sky-500/10 dark:bg-sky-500/15'
                  : 'hover:bg-slate-500/5'}"
              >
                <Icon
                  name="file"
                  size={15}
                  class="mt-0.5 {selectedFile?.nodeId === f.nodeId ? 'text-sky-600 dark:text-sky-400' : 'opacity-60'}"
                />
                <div class="min-w-0 flex-1">
                  <div class="text-[13px] font-medium truncate">{f.name}</div>
                  <div class="text-[11px] truncate" style="color: var(--tm-text-muted);">
                    {f.relPath}
                  </div>
                </div>
                <div class="text-right shrink-0 tabular-nums">
                  <div class="text-[11px] font-medium" style="color: var(--tm-text-secondary);">
                    {formatBytes(f.plainSize)}
                  </div>
                  <div class="text-[11px]" style="color: var(--tm-text-muted);">
                    {fmt(t.versions.versionCount, { count: f.versionCount })}
                  </div>
                </div>
              </button>
            {/each}
          </div>
        {/if}
      </div>

      <!-- Version Timeline -->
      <div class="lg:col-span-7 tm-surface rounded-2xl p-5 space-y-4">
        {#if !selectedFile}
          <div class="py-12 text-center text-xs space-y-2" style="color: var(--tm-text-muted);">
            <Icon name="history" size={24} class="mx-auto opacity-45" />
            <div>{t.versions.selectFileHint}</div>
          </div>
        {:else}
          <div class="border-b pb-3">
            <h2 class="text-[15px] font-semibold truncate">{selectedFile.name}</h2>
            <p class="text-xs truncate mt-0.5" style="color: var(--tm-text-muted);">
              {selectedFile.relPath}
            </p>
          </div>

          {#if loadingVersions}
            <div class="py-8 text-center text-xs" style="color: var(--tm-text-muted);">
              {t.common.loading}
            </div>
          {:else}
            <div class="space-y-2.5">
              {#each versions as ver (ver.versionId)}
                <div class="tm-subtle rounded-xl p-3.5 flex items-center justify-between gap-3 flex-wrap">
                  <div class="min-w-0 space-y-0.5">
                    <div class="flex items-center gap-2">
                      <span class="text-[13px] font-medium tabular-nums">
                        {formatTimestamp(ver.createdAt, lang)}
                      </span>
                      {#if ver.isCurrent}
                        <span
                          class="rounded-full px-2 py-0.5 text-[11px] font-medium bg-emerald-500/12 text-emerald-700 dark:text-emerald-300 border border-emerald-500/25"
                        >
                          {t.versions.currentBadge}
                        </span>
                      {/if}
                    </div>
                    <div class="text-xs tabular-nums flex items-center gap-2" style="color: var(--tm-text-muted);">
                      <span>{formatBytes(ver.plainSize)}</span>
                      <span>•</span>
                      <span>{ver.deviceName}</span>
                    </div>
                  </div>
                  <div class="flex items-center gap-1.5">
                    <button
                      type="button"
                      class="tm-btn tm-btn-secondary !py-1.5 !px-2.5 text-xs"
                      onclick={() => handleSaveCopy(ver)}
                    >
                      <Icon name="download" size={13} />
                      <span>{t.versions.saveCopy}</span>
                    </button>
                    {#if !ver.isCurrent}
                      <button
                        type="button"
                        class="tm-btn tm-btn-primary !py-1.5 !px-2.5 text-xs"
                        onclick={() => (versionToRestore = ver)}
                      >
                        <Icon name="restore" size={13} />
                        <span>{t.versions.restoreVersion}</span>
                      </button>
                    {/if}
                  </div>
                </div>
              {/each}
            </div>
          {/if}
        {/if}
      </div>
    </div>
  {:else}
    <!-- Trash View -->
    <div class="flex items-center justify-between gap-2 flex-wrap">
      <div class="relative flex-1 min-w-[220px] max-w-md">
        <Icon
          name="search"
          size={15}
          class="absolute left-3 top-1/2 -translate-y-1/2 opacity-50 pointer-events-none"
        />
        <input
          class="tm-input !pl-9"
          type="search"
          placeholder={t.versions.searchTrashPlaceholder}
          value={trashQuery}
          oninput={(e) => onTrashQueryInput(e.currentTarget.value)}
        />
      </div>
      <div class="flex items-center gap-2">
        <button
          type="button"
          class="tm-btn tm-btn-secondary"
          onclick={() => loadTrash(trashQuery)}
        >
          <Icon name="refresh" size={14} />
          <span>{t.common.refresh}</span>
        </button>
        <button
          type="button"
          class="tm-btn tm-btn-danger-soft"
          disabled={totalTrashCount === 0 || busyTrash}
          onclick={() => (confirmEmptyOpen = true)}
        >
          <Icon name="trash" size={14} />
          <span>{t.versions.emptyTrash}</span>
        </button>
      </div>
    </div>

    <div class="tm-surface rounded-2xl overflow-hidden">
      {#if loadingTrash}
        <div class="p-8 text-center text-xs" style="color: var(--tm-text-muted);">
          {t.common.loading}
        </div>
      {:else if trashItems.length === 0}
        <div class="p-10 text-center text-xs space-y-2" style="color: var(--tm-text-muted);">
          <Icon name="trash" size={24} class="mx-auto opacity-45" />
          <div>{t.versions.trashEmpty}</div>
        </div>
      {:else}
        <div class="overflow-x-auto">
          <table class="w-full text-left border-collapse text-[13px]">
            <thead>
              <tr
                class="border-b text-xs font-medium"
                style="background-color: var(--tm-bg-subtle); color: var(--tm-text-muted);"
              >
                <th class="px-4 py-2.5">{t.versions.colName}</th>
                <th class="px-4 py-2.5">{t.versions.colOriginalPath}</th>
                <th class="px-4 py-2.5">{t.versions.colSize}</th>
                <th class="px-4 py-2.5">{t.versions.colDeleted}</th>
                <th class="px-4 py-2.5">{t.versions.colRetention}</th>
                <th class="px-4 py-2.5 text-right">{t.versions.colActions}</th>
              </tr>
            </thead>
            <tbody class="divide-y">
              {#each trashItems as item (item.nodeId)}
                <tr class="hover:bg-slate-500/4">
                  <td class="px-4 py-2.5">
                    <div class="flex items-center gap-2">
                      <Icon
                        name={item.isDir ? 'folder' : 'file'}
                        size={14}
                        class={item.isDir ? 'text-sky-600 dark:text-sky-400' : 'opacity-65'}
                      />
                      <span class="font-medium truncate max-w-[200px]">{item.name}</span>
                      {#if item.isDir}
                        <span
                          class="rounded px-1.5 py-0.5 text-[10px]"
                          style="background-color: var(--tm-bg-subtle); color: var(--tm-text-muted);"
                        >
                          {t.versions.folderTag}
                        </span>
                      {/if}
                    </div>
                  </td>
                  <td class="px-4 py-2.5 text-xs truncate max-w-[220px]" style="color: var(--tm-text-muted);">
                    {item.origParentPath || '\\'}
                  </td>
                  <td class="px-4 py-2.5 text-xs tabular-nums" style="color: var(--tm-text-secondary);">
                    {formatBytes(item.plainSize)}
                  </td>
                  <td class="px-4 py-2.5 text-xs tabular-nums" style="color: var(--tm-text-muted);">
                    {formatTimestamp(item.deletedAt, lang)}
                  </td>
                  <td class="px-4 py-2.5 text-xs tabular-nums">
                    <span class="text-amber-700 dark:text-amber-300 font-medium">
                      {formatDaysLeft(item.expiresAt, lang)}
                    </span>
                  </td>
                  <td class="px-4 py-2.5">
                    <div class="flex items-center justify-end gap-1.5">
                      <button
                        type="button"
                        class="tm-btn tm-btn-secondary !py-1 !px-2.5 text-xs"
                        disabled={busyTrash}
                        onclick={() => handleRestoreTrash(item)}
                      >
                        {t.common.restore}
                      </button>
                      <button
                        type="button"
                        class="tm-btn tm-btn-danger-soft !py-1 !px-2 text-xs"
                        aria-label={t.versions.deleteForever}
                        disabled={busyTrash}
                        onclick={() => (trashToDelete = item)}
                      >
                        <Icon name="trash" size={13} />
                      </button>
                    </div>
                  </td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      {/if}
    </div>
  {/if}
</div>

<!-- Restore Version Confirm -->
<Modal
  open={versionToRestore !== null}
  title={t.versions.restoreConfirmTitle}
  closeLabel={t.common.close}
  onClose={() => (versionToRestore = null)}
  maxWidth="max-w-md"
>
  <p class="text-[13px] leading-relaxed" style="color: var(--tm-text-secondary);">
    {fmt(t.versions.restoreConfirmBody, { name: selectedFile?.name ?? '' })}
  </p>
  {#snippet footer()}
    <button type="button" class="tm-btn tm-btn-secondary" onclick={() => (versionToRestore = null)}>
      {t.common.cancel}
    </button>
    <button
      type="button"
      class="tm-btn tm-btn-primary"
      disabled={busyRestore}
      onclick={handleRestoreVersion}
    >
      {t.versions.restoreVersion}
    </button>
  {/snippet}
</Modal>

<!-- Delete Forever Confirm -->
<Modal
  open={trashToDelete !== null}
  title={t.versions.deleteConfirmTitle}
  closeLabel={t.common.close}
  onClose={() => (trashToDelete = null)}
  maxWidth="max-w-md"
>
  <p class="text-[13px] leading-relaxed" style="color: var(--tm-text-secondary);">
    {fmt(t.versions.deleteConfirmBody, { name: trashToDelete?.name ?? '' })}
  </p>
  {#snippet footer()}
    <button type="button" class="tm-btn tm-btn-secondary" onclick={() => (trashToDelete = null)}>
      {t.common.cancel}
    </button>
    <button
      type="button"
      class="tm-btn tm-btn-danger"
      disabled={busyTrash}
      onclick={handleDeleteTrashForever}
    >
      {t.versions.deleteForever}
    </button>
  {/snippet}
</Modal>

<!-- Empty Trash Confirm -->
<Modal
  open={confirmEmptyOpen}
  title={t.versions.emptyTrashConfirmTitle}
  closeLabel={t.common.close}
  onClose={() => (confirmEmptyOpen = false)}
  maxWidth="max-w-md"
>
  <p class="text-[13px] leading-relaxed" style="color: var(--tm-text-secondary);">
    {fmt(t.versions.emptyTrashConfirmBody, { count: totalTrashCount })}
  </p>
  {#snippet footer()}
    <button type="button" class="tm-btn tm-btn-secondary" onclick={() => (confirmEmptyOpen = false)}>
      {t.common.cancel}
    </button>
    <button
      type="button"
      class="tm-btn tm-btn-danger"
      disabled={busyTrash}
      onclick={handleEmptyTrash}
    >
      {t.versions.emptyTrash}
    </button>
  {/snippet}
</Modal>
