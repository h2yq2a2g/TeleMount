<script lang="ts">
  import { onDestroy, onMount } from 'svelte';
  import {
    extractErrorMessage,
    fmt,
    formatBytes,
    formatDuration,
    formatRelativeTime,
    formatTimestamp,
    getDictionary,
  } from '../../lib/i18n';
  import {
    cleanOrphans,
    compactPacks,
    createBackupSnapshot,
    getMirrorStatus,
    listAccounts,
    listChannelSnapshots,
    promoteBackupAccount,
    removeAccount,
    restoreVaultFromSnapshot,
    scanOrphans,
    syncAllMirrors,
    verifyVault,
  } from '../../lib/ipc';
  import { pushToast } from '../../lib/ui.svelte';
  import type {
    AccountMirrorEntry,
    AccountSummary,
    BackupSnapshotInfo,
    CompactReport,
    Language,
    MirrorStatus,
    OrphanReport,
    VerifyReport,
  } from '../../lib/types';
  import Icon from '../Icon.svelte';
  import Modal from '../Modal.svelte';
  import TelegramAuthFlow from '../TelegramAuthFlow.svelte';

  let {
    lang,
    connectedAccounts = 0,
    primaryConnected = false,
    onRefreshDashboard,
  }: {
    lang: Language;
    connectedAccounts?: number;
    primaryConnected?: boolean;
    onRefreshDashboard: () => Promise<void>;
  } = $props();

  const t = $derived(getDictionary(lang));

  let accounts = $state<AccountSummary[]>([]);
  let mirror = $state<MirrorStatus | null>(null);
  let snapshots = $state<BackupSnapshotInfo[]>([]);
  let snapshotsLoading = $state(false);
  let snapshotsError = $state<string | null>(null);
  let loading = $state(false);
  let initialLoaded = $state(false);
  let lastConnectivityKey = '';
  let disposed = false;

  // Modals
  let addBackupOpen = $state(false);
  let promoteTarget = $state<AccountMirrorEntry | null>(null);
  let removeTarget = $state<AccountMirrorEntry | null>(null);
  let restoreTarget = $state<BackupSnapshotInfo | null>(null);
  let restorePassphrase = $state('');
  let confirmCleanOpen = $state(false);

  // Maintenance state & reports
  let busyMirror = $state(false);
  let busySnapshot = $state(false);
  let busyCompact = $state(false);
  let busyOrphans = $state(false);
  let busyVerify = $state(false);
  let compactReport = $state<CompactReport | null>(null);
  let orphanReport = $state<OrphanReport | null>(null);
  let verifyReport = $state<VerifyReport | null>(null);

  const primaryEntry = $derived(mirror?.accounts.find((a) => a.role === 'primary') ?? null);
  const backupEntries = $derived(mirror?.accounts.filter((a) => a.role === 'backup') ?? []);
  const backupCards = $derived(
    backupEntries.map((entry) => ({
      entry,
      meta: accounts.find((a) => a.accountId === entry.accountId) ?? null,
    })),
  );
  const primaryAccountMeta = $derived(
    accounts.find((a) => a.accountId === primaryEntry?.accountId) ?? null,
  );
  const connectivityKey = $derived(`${connectedAccounts}:${primaryConnected}`);

  function mirrorTotal(entry: AccountMirrorEntry): number {
    return mirror?.totalLiveBlobs ?? entry.replicatedBlobs + entry.pendingBlobs;
  }

  function mirrorPct(entry: AccountMirrorEntry): number {
    const total = Math.max(1, mirrorTotal(entry));
    return Math.min(100, Math.round((entry.replicatedBlobs / total) * 100));
  }

  $effect(() => {
    const key = connectivityKey;
    if (!initialLoaded) return;
    if (key === lastConnectivityKey) return;
    lastConnectivityKey = key;
    void listAccounts()
      .then((accs) => {
        if (!disposed) accounts = accs;
      })
      .catch(() => {});
  });

  onMount(async () => {
    lastConnectivityKey = connectivityKey;
    await refreshAll();
    if (!disposed) initialLoaded = true;
  });

  onDestroy(() => {
    disposed = true;
  });

  async function refreshSnapshots() {
    snapshotsLoading = true;
    snapshotsError = null;
    try {
      const snaps = await listChannelSnapshots(null);
      if (!disposed) {
        snapshots = snaps;
      }
    } catch (err) {
      if (!disposed) {
        snapshotsError = extractErrorMessage(err);
      }
    } finally {
      if (!disposed) snapshotsLoading = false;
    }
  }

  async function refreshAll() {
    loading = true;
    try {
      // Load local SQLite account & mirror state independently from live Telegram snapshot RPCs
      // so Primary offline/banned NEVER hides accounts or blocks Promote to Primary!
      const [accsRes, mirRes] = await Promise.allSettled([listAccounts(), getMirrorStatus()]);
      if (disposed) return;
      if (accsRes.status === 'fulfilled') {
        accounts = accsRes.value;
      } else {
        pushToast(extractErrorMessage(accsRes.reason), 'error');
      }
      if (mirRes.status === 'fulfilled') {
        mirror = mirRes.value;
      } else {
        pushToast(extractErrorMessage(mirRes.reason), 'error');
      }
    } finally {
      if (!disposed) loading = false;
    }
    await refreshSnapshots();
  }

  async function handleSyncAllMirrors() {
    busyMirror = true;
    try {
      await syncAllMirrors();
      pushToast(t.accounts.syncStarted, 'info');
      await refreshAll();
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyMirror = false;
    }
  }

  async function handlePromote() {
    if (!promoteTarget) return;
    const target = promoteTarget;
    busyMirror = true;
    try {
      mirror = await promoteBackupAccount(target.accountId);
      promoteTarget = null;
      pushToast(fmt(t.accounts.promotedToast, { label: target.label }), 'success');
      await Promise.all([refreshAll(), onRefreshDashboard()]);
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyMirror = false;
    }
  }

  async function handleRemove() {
    if (!removeTarget) return;
    const target = removeTarget;
    busyMirror = true;
    try {
      mirror = await removeAccount(target.accountId);
      removeTarget = null;
      pushToast(fmt(t.accounts.removedToast, { label: target.label }), 'success');
      await Promise.all([refreshAll(), onRefreshDashboard()]);
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyMirror = false;
    }
  }

  async function handleBackupNow() {
    busySnapshot = true;
    try {
      const snap = await createBackupSnapshot();
      pushToast(fmt(t.accounts.backupCreated, { file: snap.fileName }), 'success');
      await refreshSnapshots();
      await onRefreshDashboard();
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busySnapshot = false;
    }
  }

  async function handleRestoreSnapshot() {
    if (!restoreTarget || restorePassphrase.trim().length < 8) return;
    busySnapshot = true;
    try {
      await restoreVaultFromSnapshot({
        tgMsgId: restoreTarget.tgMsgId,
        passphrase: restorePassphrase.trim(),
        accountId: restoreTarget.accountId,
      });
      restoreTarget = null;
      restorePassphrase = '';
      pushToast(t.accounts.restoredToast, 'success');
      await Promise.all([refreshAll(), onRefreshDashboard()]);
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busySnapshot = false;
    }
  }

  async function handleCompact() {
    busyCompact = true;
    try {
      const rep = await compactPacks();
      compactReport = rep;
      pushToast(
        fmt(t.accounts.compactDone, {
          compacted: rep.packsCompacted,
          scanned: rep.packsScanned,
          bytes: formatBytes(rep.deadBytesReclaimed),
        }),
        'success',
      );
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyCompact = false;
    }
  }

  async function handleScanOrphans() {
    busyOrphans = true;
    try {
      orphanReport = await scanOrphans();
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyOrphans = false;
    }
  }

  async function handleCleanOrphans() {
    busyOrphans = true;
    try {
      const rep = await cleanOrphans();
      orphanReport = rep;
      confirmCleanOpen = false;
      pushToast(
        fmt(t.accounts.orphansCleaned, {
          bytes: formatBytes(rep.orphanBlobBytes + rep.stalePendingPackBytes),
          deletes: rep.queuedTgDeletes,
        }),
        'success',
      );
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyOrphans = false;
    }
  }

  async function handleVerify() {
    busyVerify = true;
    try {
      const rep = await verifyVault();
      verifyReport = rep;
      pushToast(
        fmt(rep.ok ? t.accounts.verifyOk : t.accounts.verifyIssues, {
          blobs: rep.checkedBlobs,
        }),
        rep.ok ? 'success' : 'warning',
      );
    } catch (err) {
      pushToast(extractErrorMessage(err), 'error');
    } finally {
      busyVerify = false;
    }
  }
</script>

<div class="space-y-4 tm-fade-in">
  <div class="flex items-center justify-between gap-3 flex-wrap">
    <h1 class="text-xl font-semibold tracking-tight">{t.accounts.title}</h1>
    <div class="flex items-center gap-2">
      <button
        type="button"
        class="tm-btn tm-btn-secondary"
        disabled={busyMirror || backupEntries.length === 0}
        onclick={handleSyncAllMirrors}
      >
        <Icon name="refresh" size={14} class={busyMirror ? 'animate-spin' : ''} />
        <span>{t.accounts.syncAll}</span>
      </button>
      <button
        type="button"
        class="tm-btn tm-btn-primary"
        onclick={() => (addBackupOpen = true)}
      >
        <Icon name="plus" size={14} />
        <span>{t.accounts.addBackup}</span>
      </button>
    </div>
  </div>

  <!-- Primary Account Card -->
  <section class="tm-surface rounded-2xl p-5 space-y-3">
    <div class="flex items-center justify-between gap-3">
      <h2 class="text-[14px] font-semibold">{t.accounts.primaryTitle}</h2>
      {#if mirror}
        <span class="text-xs tabular-nums" style="color: var(--tm-text-muted);">
          {mirror.totalLiveBlobs.toLocaleString()} blobs
        </span>
      {/if}
    </div>

    {#if loading && !primaryEntry}
      <div class="text-xs py-2" style="color: var(--tm-text-muted);">{t.common.loading}</div>
    {:else if !primaryEntry}
      <div class="text-xs py-2" style="color: var(--tm-text-muted);">{t.accounts.noPrimary}</div>
    {:else}
      <div class="tm-subtle rounded-xl p-3.5 flex items-center justify-between gap-3 flex-wrap">
        <div class="flex items-center gap-3 min-w-0">
          <div class="w-9 h-9 rounded-xl bg-sky-500/15 text-sky-600 dark:text-sky-400 flex items-center justify-center shrink-0">
            <Icon name="shield" size={18} />
          </div>
          <div class="min-w-0">
            <div class="flex items-center gap-2 flex-wrap">
              <span class="text-[14px] font-semibold truncate">{primaryEntry.label}</span>
              <span class="rounded-full px-2 py-0.5 text-[11px] font-medium bg-sky-500/15 text-sky-700 dark:text-sky-300 border border-sky-500/25">
                {t.accounts.rolePrimary}
              </span>
            </div>
            <div class="text-xs mt-0.5 truncate" style="color: var(--tm-text-muted);">
              {primaryEntry.channelTitle}
              {#if primaryAccountMeta?.phoneHint}
                • {primaryAccountMeta.phoneHint}
              {/if}
            </div>
          </div>
        </div>
        <div class="flex items-center gap-2 text-xs">
          <span
            class="inline-flex items-center gap-1.5 font-medium {primaryAccountMeta?.connected
              ? 'text-emerald-600 dark:text-emerald-400'
              : 'text-rose-600 dark:text-rose-400'}"
          >
            <span
              class="w-2 h-2 rounded-full {primaryAccountMeta?.connected ? 'bg-emerald-500' : 'bg-rose-500'}"
            ></span>
            {primaryAccountMeta?.connected ? t.sidebar.online : t.sidebar.offline}
          </span>
        </div>
      </div>
      {#if primaryEntry.lastError}
        <div class="rounded-lg border border-amber-400/50 bg-amber-50/70 dark:bg-amber-950/35 px-3 py-2 text-xs text-amber-900 dark:text-amber-200 break-words">
          {fmt(t.accounts.mirrorLastError, { error: primaryEntry.lastError })}
        </div>
      {/if}
    {/if}
  </section>

  <!-- Backup Mirror Accounts -->
  <section class="tm-surface rounded-2xl p-5 space-y-3">
    <div>
      <h2 class="text-[14px] font-semibold">{t.accounts.mirrorsTitle}</h2>
      <p class="text-xs mt-0.5" style="color: var(--tm-text-muted);">{t.accounts.mirrorsSubtitle}</p>
    </div>

    {#if backupEntries.length === 0}
      <div class="tm-subtle rounded-xl p-5 text-center text-xs" style="color: var(--tm-text-muted);">
        {t.accounts.noMirrors}
      </div>
    {:else}
      <div class="space-y-2.5">
        {#each backupCards as { entry, meta } (entry.accountId)}
          <div class="tm-subtle rounded-xl p-4 space-y-2.5">
            <div class="flex items-start justify-between gap-3 flex-wrap">
              <div class="min-w-0">
                <div class="flex items-center gap-2 flex-wrap">
                  <span class="text-[14px] font-semibold">{entry.label}</span>
                  <span
                    class="rounded-full px-2 py-0.5 text-[11px] font-medium"
                    style="background-color: var(--tm-bg-elevated); color: var(--tm-text-secondary); border: 1px solid var(--tm-border);"
                  >
                    {t.accounts.roleBackup}
                  </span>
                  <span
                    class="inline-flex items-center gap-1.5 text-xs font-medium {meta?.connected
                      ? 'text-emerald-600 dark:text-emerald-400'
                      : 'text-rose-600 dark:text-rose-400'}"
                  >
                    <span
                      class="w-1.5 h-1.5 rounded-full {meta?.connected ? 'bg-emerald-500' : 'bg-rose-500'}"
                    ></span>
                    {meta?.connected ? t.sidebar.online : t.sidebar.offline}
                  </span>
                </div>
                <div class="text-xs mt-0.5" style="color: var(--tm-text-muted);">
                  {entry.channelTitle}
                  {#if meta?.phoneHint}
                    • {meta.phoneHint}
                  {/if}
                  • {formatRelativeTime(entry.lastMirroredAt, lang)}
                </div>
              </div>
              <div class="flex items-center gap-2">
                <button
                  type="button"
                  class="tm-btn tm-btn-secondary !py-1.5 !px-2.5 text-xs"
                  disabled={busyMirror}
                  onclick={() => (promoteTarget = entry)}
                >
                  {t.accounts.promote}
                </button>
                <button
                  type="button"
                  class="tm-btn tm-btn-danger-soft !py-1.5 !px-2 text-xs"
                  aria-label={t.common.remove}
                  disabled={busyMirror}
                  onclick={() => (removeTarget = entry)}
                >
                  <Icon name="trash" size={13} />
                </button>
              </div>
            </div>

            <div class="space-y-1">
              <div class="h-1.5 w-full rounded-full overflow-hidden bg-slate-200 dark:bg-slate-800">
                <div
                  class="h-full bg-emerald-500 transition-[width] duration-200"
                  style="width: {mirrorPct(entry)}%"
                ></div>
              </div>
              <div class="flex items-center justify-between text-xs tabular-nums" style="color: var(--tm-text-muted);">
                <span>
                  {fmt(t.accounts.replicated, {
                    done: entry.replicatedBlobs,
                    total: mirrorTotal(entry),
                  })}
                  ({mirrorPct(entry)}%)
                </span>
                <span class="flex items-center gap-2">
                  {#if entry.pendingBlobs > 0}
                    <span>{fmt(t.accounts.pendingCount, { count: entry.pendingBlobs })}</span>
                  {/if}
                  {#if entry.failedBlobs > 0}
                    <span class="text-rose-600 dark:text-rose-400 font-medium">
                      {fmt(t.accounts.failedCount, { count: entry.failedBlobs })}
                    </span>
                  {/if}
                </span>
              </div>
              {#if entry.lastError}
                <div class="mt-1.5 rounded-lg border border-rose-300/60 bg-rose-50/70 dark:border-rose-800/70 dark:bg-rose-950/40 px-2.5 py-1.5 text-xs text-rose-800 dark:text-rose-200 break-words">
                  {fmt(t.accounts.mirrorLastError, { error: entry.lastError })}
                </div>
              {/if}
            </div>
          </div>
        {/each}
      </div>
    {/if}
  </section>

  <!-- Encrypted .tm2db Snapshots -->
  <section class="tm-surface rounded-2xl overflow-hidden">
    <div class="p-5 flex items-start justify-between gap-3 flex-wrap border-b">
      <div>
        <h2 class="text-[14px] font-semibold">{t.accounts.snapshotsTitle}</h2>
        <p class="text-xs mt-0.5" style="color: var(--tm-text-muted);">{t.accounts.snapshotsSubtitle}</p>
      </div>
      <button
        type="button"
        class="tm-btn tm-btn-primary"
        disabled={busySnapshot}
        onclick={handleBackupNow}
      >
        <Icon name="shield" size={14} />
        <span>{t.accounts.backupNow}</span>
      </button>
    </div>

    {#if snapshotsError}
      <div class="p-4 flex items-center justify-between gap-3 flex-wrap border-b bg-amber-50/60 dark:bg-amber-950/30 text-xs text-amber-900 dark:text-amber-200">
        <div class="flex items-start gap-2 min-w-0">
          <Icon name="warning" size={14} class="mt-0.5 shrink-0 text-amber-600 dark:text-amber-400" />
          <span class="break-words">{fmt(t.accounts.snapshotsLoadError, { error: snapshotsError })}</span>
        </div>
        <button
          type="button"
          class="tm-btn tm-btn-secondary !py-1 !px-2.5 text-xs shrink-0"
          disabled={snapshotsLoading}
          onclick={() => void refreshSnapshots()}
        >
          <Icon name="refresh" size={12} class={snapshotsLoading ? 'animate-spin' : ''} />
          <span>{t.common.retry}</span>
        </button>
      </div>
    {/if}

    {#if snapshotsLoading && snapshots.length === 0}
      <div class="p-6 text-center text-xs" style="color: var(--tm-text-muted);">
        {t.common.loading}
      </div>
    {:else if snapshots.length === 0}
      <div class="p-6 text-center text-xs" style="color: var(--tm-text-muted);">
        {t.accounts.noSnapshots}
      </div>
    {:else}
      <div class="overflow-x-auto">
        <table class="w-full text-left border-collapse text-[13px]">
          <thead>
            <tr
              class="border-b text-xs font-medium"
              style="background-color: var(--tm-bg-subtle); color: var(--tm-text-muted);"
            >
              <th class="px-5 py-2.5">{t.accounts.colFile}</th>
              <th class="px-4 py-2.5">{t.accounts.colWatermark}</th>
              <th class="px-4 py-2.5">{t.accounts.colSize}</th>
              <th class="px-4 py-2.5">{t.accounts.colCreated}</th>
              <th class="px-5 py-2.5 text-right">{t.versions.colActions}</th>
            </tr>
          </thead>
          <tbody class="divide-y">
            {#each snapshots as snap (snap.tgMsgId)}
              <tr class="hover:bg-slate-500/4">
                <td class="px-5 py-2.5 font-mono text-xs">{snap.fileName}</td>
                <td class="px-4 py-2.5 text-xs tabular-nums" style="color: var(--tm-text-secondary);">
                  #{snap.watermarkMsgId}
                </td>
                <td class="px-4 py-2.5 text-xs tabular-nums" style="color: var(--tm-text-secondary);">
                  {formatBytes(snap.cipherSize)}
                </td>
                <td class="px-4 py-2.5 text-xs tabular-nums" style="color: var(--tm-text-muted);">
                  {formatTimestamp(snap.createdAt, lang)}
                </td>
                <td class="px-5 py-2.5 text-right">
                  <button
                    type="button"
                    class="tm-btn tm-btn-secondary !py-1 !px-2.5 text-xs"
                    onclick={() => {
                      restorePassphrase = '';
                      restoreTarget = snap;
                    }}
                  >
                    {t.accounts.restoreSnapshot}
                  </button>
                </td>
              </tr>
            {/each}
          </tbody>
        </table>
      </div>
    {/if}
  </section>

  <!-- Vault Maintenance Tools -->
  <section class="tm-surface rounded-2xl p-5 space-y-4">
    <h2 class="text-[14px] font-semibold">{t.accounts.maintenanceTitle}</h2>

    <div class="grid grid-cols-1 md:grid-cols-3 gap-3">
      <!-- Compact Packs -->
      <div class="tm-subtle rounded-xl p-4 flex flex-col justify-between gap-3">
        <div>
          <div class="text-[13px] font-semibold">{t.accounts.compactTitle}</div>
          <p class="text-xs mt-1 leading-relaxed" style="color: var(--tm-text-muted);">
            {t.accounts.compactDesc}
          </p>
          {#if compactReport}
            <div class="mt-2.5 text-xs tabular-nums space-y-0.5 text-emerald-700 dark:text-emerald-300">
              <div>{compactReport.packsCompacted}/{compactReport.packsScanned} packs</div>
              <div>{formatBytes(compactReport.deadBytesReclaimed)} • {formatDuration(compactReport.durationMs / 1000)}</div>
            </div>
          {/if}
        </div>
        <button
          type="button"
          class="tm-btn tm-btn-secondary w-full"
          disabled={busyCompact}
          onclick={handleCompact}
        >
          <Icon name="refresh" size={14} class={busyCompact ? 'animate-spin' : ''} />
          <span>{t.accounts.compactBtn}</span>
        </button>
      </div>

      <!-- Scan & Clean Orphans -->
      <div class="tm-subtle rounded-xl p-4 flex flex-col justify-between gap-3">
        <div>
          <div class="text-[13px] font-semibold">{t.accounts.orphansTitle}</div>
          <p class="text-xs mt-1 leading-relaxed" style="color: var(--tm-text-muted);">
            {t.accounts.orphansDesc}
          </p>
          {#if orphanReport}
            <div class="mt-2.5 text-xs tabular-nums space-y-0.5" style="color: var(--tm-text-secondary);">
              <div>{orphanReport.orphanBlobs} blobs ({formatBytes(orphanReport.orphanBlobBytes)})</div>
              <div>{orphanReport.stalePendingPacks} stale packs • {orphanReport.unreferencedVersions} versions</div>
            </div>
          {/if}
        </div>
        <div class="flex flex-wrap gap-2">
          <button
            type="button"
            class="tm-btn tm-btn-secondary flex-1 min-w-fit"
            disabled={busyOrphans}
            onclick={handleScanOrphans}
          >
            {t.accounts.scanOrphansBtn}
          </button>
          {#if orphanReport && !orphanReport.cleaned && (orphanReport.orphanBlobs > 0 || orphanReport.stalePendingPacks > 0)}
            <button
              type="button"
              class="tm-btn tm-btn-danger-soft flex-1 min-w-fit"
              disabled={busyOrphans}
              onclick={() => (confirmCleanOpen = true)}
            >
              {t.accounts.cleanOrphansBtn}
            </button>
          {/if}
        </div>
      </div>

      <!-- Verify Vault -->
      <div class="tm-subtle rounded-xl p-4 flex flex-col justify-between gap-3">
        <div>
          <div class="text-[13px] font-semibold">{t.accounts.verifyTitle}</div>
          <p class="text-xs mt-1 leading-relaxed" style="color: var(--tm-text-muted);">
            {t.accounts.verifyDesc}
          </p>
          {#if verifyReport}
            <div
              class="mt-2.5 text-xs tabular-nums space-y-0.5 {verifyReport.ok
                ? 'text-emerald-700 dark:text-emerald-300'
                : 'text-amber-700 dark:text-amber-300'}"
            >
              <div>{verifyReport.checkedBlobs} blobs checked</div>
              <div>
                {verifyReport.missingBlobs} missing • {verifyReport.corruptBlobs} corrupt • {verifyReport.missingReplicas} replicas
              </div>
              {#if !verifyReport.ok && verifyReport.issues.length > 0}
                <div class="pt-1 font-medium">{t.accounts.verifyIssuesListTitle}</div>
                <ul class="space-y-0.5 text-[11px] list-disc pl-4 max-h-28 overflow-y-auto break-words">
                  {#each verifyReport.issues as issue, i (i)}
                    <li>{issue}</li>
                  {/each}
                </ul>
              {/if}
            </div>
          {/if}
        </div>
        <button
          type="button"
          class="tm-btn tm-btn-secondary w-full"
          disabled={busyVerify}
          onclick={handleVerify}
        >
          <Icon name="check" size={14} />
          <span>{t.accounts.verifyBtn}</span>
        </button>
      </div>
    </div>
  </section>
</div>

<!-- Add Backup Account Modal -->
<Modal
  open={addBackupOpen}
  title={t.accounts.addBackup}
  subtitle={t.accounts.mirrorsSubtitle}
  closeLabel={t.common.close}
  maxWidth="max-w-xl"
  onClose={() => (addBackupOpen = false)}
>
  <TelegramAuthFlow
    {lang}
    role="backup"
    showLabelField={true}
    onComplete={async () => {
      addBackupOpen = false;
      await Promise.all([refreshAll(), onRefreshDashboard()]);
    }}
  />
</Modal>

<!-- Promote Backup Confirm -->
<Modal
  open={promoteTarget !== null}
  title={t.accounts.promoteTitle}
  closeLabel={t.common.close}
  maxWidth="max-w-md"
  onClose={() => (promoteTarget = null)}
>
  <p class="text-[13px] leading-relaxed" style="color: var(--tm-text-secondary);">
    {fmt(t.accounts.promoteBody, { label: promoteTarget?.label ?? '' })}
  </p>
  {#snippet footer()}
    <button type="button" class="tm-btn tm-btn-secondary" onclick={() => (promoteTarget = null)}>
      {t.common.cancel}
    </button>
    <button
      type="button"
      class="tm-btn tm-btn-primary"
      disabled={busyMirror}
      onclick={handlePromote}
    >
      {t.accounts.promote}
    </button>
  {/snippet}
</Modal>

<!-- Remove Backup Confirm -->
<Modal
  open={removeTarget !== null}
  title={t.accounts.removeTitle}
  closeLabel={t.common.close}
  maxWidth="max-w-md"
  onClose={() => (removeTarget = null)}
>
  <p class="text-[13px] leading-relaxed" style="color: var(--tm-text-secondary);">
    {fmt(t.accounts.removeBody, { label: removeTarget?.label ?? '' })}
  </p>
  {#snippet footer()}
    <button type="button" class="tm-btn tm-btn-secondary" onclick={() => (removeTarget = null)}>
      {t.common.cancel}
    </button>
    <button
      type="button"
      class="tm-btn tm-btn-danger"
      disabled={busyMirror}
      onclick={handleRemove}
    >
      {t.common.remove}
    </button>
  {/snippet}
</Modal>

<!-- Restore Snapshot Confirm -->
<Modal
  open={restoreTarget !== null}
  title={fmt(t.accounts.restoreTitle, { file: restoreTarget?.fileName ?? '' })}
  closeLabel={t.common.close}
  maxWidth="max-w-md"
  onClose={() => (restoreTarget = null)}
>
  <div class="space-y-3">
    <p class="text-[13px] leading-relaxed" style="color: var(--tm-text-secondary);">
      {t.accounts.restoreBody}
    </p>
    <label class="block space-y-1">
      <span class="text-xs font-medium" style="color: var(--tm-text-secondary);">
        {t.accounts.restorePassphrase}
      </span>
      <input
        type="password"
        class="tm-input"
        bind:value={restorePassphrase}
        placeholder="••••••••••••"
      />
    </label>
  </div>
  {#snippet footer()}
    <button type="button" class="tm-btn tm-btn-secondary" onclick={() => (restoreTarget = null)}>
      {t.common.cancel}
    </button>
    <button
      type="button"
      class="tm-btn tm-btn-primary"
      disabled={busySnapshot || restorePassphrase.trim().length < 8}
      onclick={handleRestoreSnapshot}
    >
      {t.accounts.restoreConfirm}
    </button>
  {/snippet}
</Modal>

<!-- Clean Orphans Confirm -->
<Modal
  open={confirmCleanOpen}
  title={t.accounts.cleanConfirmTitle}
  closeLabel={t.common.close}
  maxWidth="max-w-md"
  onClose={() => (confirmCleanOpen = false)}
>
  <p class="text-[13px] leading-relaxed" style="color: var(--tm-text-secondary);">
    {fmt(t.accounts.cleanConfirmBody, {
      blobs: orphanReport?.orphanBlobs ?? 0,
      bytes: formatBytes(
        (orphanReport?.orphanBlobBytes ?? 0) + (orphanReport?.stalePendingPackBytes ?? 0),
      ),
      packs: orphanReport?.stalePendingPacks ?? 0,
    })}
  </p>
  {#snippet footer()}
    <button type="button" class="tm-btn tm-btn-secondary" onclick={() => (confirmCleanOpen = false)}>
      {t.common.cancel}
    </button>
    <button
      type="button"
      class="tm-btn tm-btn-danger"
      disabled={busyOrphans}
      onclick={handleCleanOrphans}
    >
      {t.accounts.cleanOrphansBtn}
    </button>
  {/snippet}
</Modal>
