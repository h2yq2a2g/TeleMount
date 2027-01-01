import { invoke } from '@tauri-apps/api/core';
import { listen, type UnlistenFn } from '@tauri-apps/api/event';
import { open, save } from '@tauri-apps/plugin-dialog';
import type {
  AccountRole,
  AccountSummary,
  AddSyncPairRequest,
  AppSettings,
  BackupSnapshotInfo,
  ChannelSummary,
  CompactReport,
  ConflictResolution,
  DashboardOverview,
  DriveInfo,
  FreeCacheResult,
  Language,
  MirrorStatus,
  OnboardingState,
  OrphanReport,
  ProxyValidationResult,
  QrLoginState,
  StorageValidationResult,
  SuggestedStoragePaths,
  SyncConflict,
  SyncFolderPair,
  TgAuthStatus,
  TransferItem,
  TrashEntry,
  UpdateInfo,
  VaultFileEntry,
  VerifyReport,
  VersionEntry,
} from './types';

export const TAURI_EVENTS = {
  transfers: 'tm:transfers',
  dashboard: 'tm:dashboard',
  conflict: 'tm:conflict',
  update: 'tm:update',
} as const;

export function isTauriRuntime(): boolean {
  return typeof window !== 'undefined' && '__TAURI_INTERNALS__' in window;
}

async function getMock() {
  return import('./mock');
}

async function call<T>(cmd: string, args?: Record<string, unknown>): Promise<T> {
  if (isTauriRuntime()) {
    return invoke<T>(cmd, args);
  }
  if (import.meta.env.DEV) {
    const mock = await getMock();
    return mock.handleMockCommand<T>(cmd, args);
  }
  throw new Error(`Tauri runtime unavailable for command: ${cmd}`);
}

// --- Core & Onboarding ---

export function getAppVersion(): Promise<string> {
  return call<string>('get_app_version');
}

export function getOnboardingState(): Promise<OnboardingState> {
  return call<OnboardingState>('get_onboarding_state');
}

export function listDrives(): Promise<DriveInfo[]> {
  return call<DriveInfo[]>('list_drives');
}

export function suggestStoragePaths(): Promise<SuggestedStoragePaths> {
  return call<SuggestedStoragePaths>('suggest_storage_paths');
}

export function validateStoragePath(path: string): Promise<StorageValidationResult> {
  return call<StorageValidationResult>('validate_storage_path', { path });
}

export function saveStorageConfig(params: {
  syncRoot: string;
  dataDir: string;
  cacheLimitBytes: number;
}): Promise<OnboardingState> {
  return call<OnboardingState>('save_storage_config', params);
}

export function generateVaultPassphrase(): Promise<string> {
  return call<string>('generate_vault_passphrase');
}

export function saveRecoveryKeyFile(path: string, content: string): Promise<void> {
  return call<void>('save_recovery_key_file', { path, content });
}

export function setLanguage(language: Language): Promise<Language> {
  return call<Language>('set_language', { language });
}

export function initNewVault(passphrase: string): Promise<OnboardingState> {
  return call<OnboardingState>('init_new_vault', { passphrase });
}

export function listChannelSnapshots(accountId?: string | null): Promise<BackupSnapshotInfo[]> {
  return call<BackupSnapshotInfo[]>('list_channel_snapshots', {
    accountId: accountId ?? null,
  });
}

export function restoreVaultFromSnapshot(params: {
  tgMsgId: number;
  passphrase: string;
  accountId?: string | null;
}): Promise<OnboardingState> {
  return call<OnboardingState>('restore_vault_from_snapshot', {
    tgMsgId: params.tgMsgId,
    passphrase: params.passphrase,
    accountId: params.accountId ?? null,
  });
}

// --- Telegram Auth & Channel Selection (Onboarding + Backup Mirrors) ---

export function tgStartQrLogin(params: {
  apiId: number;
  apiHash: string;
  role: AccountRole;
  label?: string | null;
}): Promise<QrLoginState> {
  return call<QrLoginState>('tg_start_qr_login', {
    apiId: params.apiId,
    apiHash: params.apiHash,
    role: params.role,
    label: params.label ?? null,
  });
}

export function tgPollQrLogin(sessionKey: string): Promise<TgAuthStatus> {
  return call<TgAuthStatus>('tg_poll_qr_login', { sessionKey });
}

export function tgSendPhoneCode(params: {
  apiId: number;
  apiHash: string;
  phone: string;
  role: AccountRole;
  label?: string | null;
}): Promise<TgAuthStatus> {
  return call<TgAuthStatus>('tg_send_phone_code', {
    apiId: params.apiId,
    apiHash: params.apiHash,
    phone: params.phone,
    role: params.role,
    label: params.label ?? null,
  });
}

export function tgVerifyPhoneCode(sessionKey: string, code: string): Promise<TgAuthStatus> {
  return call<TgAuthStatus>('tg_verify_phone_code', { sessionKey, code });
}

export function tgVerify2faPassword(sessionKey: string, password: string): Promise<TgAuthStatus> {
  return call<TgAuthStatus>('tg_verify_2fa_password', { sessionKey, password });
}

export function tgListChannels(sessionKey: string): Promise<ChannelSummary[]> {
  return call<ChannelSummary[]>('tg_list_channels', { sessionKey });
}

export function tgCreatePrivateChannel(
  sessionKey: string,
  title: string,
): Promise<ChannelSummary> {
  return call<ChannelSummary>('tg_create_private_channel', { sessionKey, title });
}

export function tgSelectChannel(params: {
  sessionKey: string;
  channelId: number;
  accessHash: number;
  title: string;
}): Promise<AccountSummary> {
  return call<AccountSummary>('tg_select_channel', params);
}

export function tgCancelAuth(sessionKey: string): Promise<void> {
  return call<void>('tg_cancel_auth', { sessionKey });
}

// --- Dashboard & Sync Controls ---

export function getDashboardOverview(): Promise<DashboardOverview> {
  return call<DashboardOverview>('get_dashboard_overview');
}

export function setSyncPaused(paused: boolean): Promise<boolean> {
  return call<boolean>('set_sync_paused', { paused });
}

export function triggerSyncNow(): Promise<void> {
  return call<void>('trigger_sync_now');
}

export function openSyncRoot(): Promise<void> {
  return call<void>('open_sync_root');
}

export function freeUnpinnedCache(): Promise<FreeCacheResult> {
  return call<FreeCacheResult>('free_unpinned_cache');
}

export function listConflicts(): Promise<SyncConflict[]> {
  return call<SyncConflict[]>('list_conflicts');
}

export function resolveConflict(
  conflictId: string,
  resolution: ConflictResolution,
): Promise<void> {
  return call<void>('resolve_conflict', { conflictId, resolution });
}

export function clearRecentActivity(): Promise<void> {
  return call<void>('clear_recent_activity');
}

// --- Version Browser & Trash ---

export function searchVaultFiles(query: string, limit = 60): Promise<VaultFileEntry[]> {
  return call<VaultFileEntry[]>('search_vault_files', { query, limit });
}

export function resolveNodeByLocalPath(path: string): Promise<VaultFileEntry | null> {
  return call<VaultFileEntry | null>('resolve_node_by_local_path', { path });
}

export function listFileVersions(nodeId: string): Promise<VersionEntry[]> {
  return call<VersionEntry[]>('list_file_versions', { nodeId });
}

export function restoreFileVersion(nodeId: string, versionId: string): Promise<void> {
  return call<void>('restore_file_version', { nodeId, versionId });
}

export function saveVersionCopy(
  nodeId: string,
  versionId: string,
  destinationPath: string,
): Promise<void> {
  return call<void>('save_version_copy', { nodeId, versionId, destinationPath });
}

export function listTrash(query = ''): Promise<TrashEntry[]> {
  return call<TrashEntry[]>('list_trash', { query });
}

export function restoreTrashItem(nodeId: string): Promise<void> {
  return call<void>('restore_trash_item', { nodeId });
}

export function deleteTrashItem(nodeId: string): Promise<void> {
  return call<void>('delete_trash_item', { nodeId });
}

export function emptyTrash(): Promise<number> {
  return call<number>('empty_trash');
}

// --- Local Folder Sync ---

export function listLocalSyncPairs(): Promise<SyncFolderPair[]> {
  return call<SyncFolderPair[]>('list_local_sync_pairs');
}

export function addLocalSyncPair(req: AddSyncPairRequest): Promise<SyncFolderPair> {
  return call<SyncFolderPair>('add_local_sync_pair', { ...req });
}

export function updateLocalSyncPair(pair: SyncFolderPair): Promise<SyncFolderPair> {
  return call<SyncFolderPair>('update_local_sync_pair', { pair });
}

export function removeLocalSyncPair(pairId: string): Promise<void> {
  return call<void>('remove_local_sync_pair', { pairId });
}

export function triggerLocalSyncPair(pairId: string): Promise<void> {
  return call<void>('trigger_local_sync_pair', { pairId });
}

export function getDefaultIgnorePatterns(): Promise<string[]> {
  return call<string[]>('get_default_ignore_patterns');
}

export function resetDefaultIgnorePatterns(): Promise<string[]> {
  return call<string[]>('reset_default_ignore_patterns');
}

export function saveGlobalIgnorePatterns(patterns: string[]): Promise<string[]> {
  return call<string[]>('save_global_ignore_patterns', { patterns });
}

// --- Accounts, Snapshots & Maintenance ---

export function listAccounts(): Promise<AccountSummary[]> {
  return call<AccountSummary[]>('list_accounts');
}

export function getMirrorStatus(): Promise<MirrorStatus> {
  return call<MirrorStatus>('get_mirror_status');
}

export function syncAllMirrors(): Promise<void> {
  return call<void>('sync_all_mirrors');
}

export function promoteBackupAccount(accountId: string): Promise<MirrorStatus> {
  return call<MirrorStatus>('promote_backup_account', { accountId });
}

export function removeAccount(accountId: string): Promise<MirrorStatus> {
  return call<MirrorStatus>('remove_account', { accountId });
}

export function createBackupSnapshot(): Promise<BackupSnapshotInfo> {
  return call<BackupSnapshotInfo>('create_backup_snapshot');
}

export function compactPacks(): Promise<CompactReport> {
  return call<CompactReport>('compact_packs');
}

export function scanOrphans(): Promise<OrphanReport> {
  return call<OrphanReport>('scan_orphans');
}

export function cleanOrphans(): Promise<OrphanReport> {
  return call<OrphanReport>('clean_orphans');
}

export function verifyVault(): Promise<VerifyReport> {
  return call<VerifyReport>('verify_vault');
}

// --- Settings, Proxy & Updates ---

export function getSettings(): Promise<AppSettings> {
  return call<AppSettings>('get_settings');
}

export function saveSettings(settings: AppSettings): Promise<AppSettings> {
  return call<AppSettings>('save_settings', { settings });
}

export function validateProxy(proxyUrl: string | null): Promise<ProxyValidationResult> {
  return call<ProxyValidationResult>('validate_proxy', { proxyUrl });
}

export function getLatestUpdate(): Promise<UpdateInfo | null> {
  return call<UpdateInfo | null>('get_latest_update');
}

export function checkForUpdates(): Promise<UpdateInfo> {
  return call<UpdateInfo>('check_for_updates');
}

export function installUpdate(): Promise<void> {
  return call<void>('install_update');
}

// --- Native Dialogs & External Links ---

export async function pickFolder(options?: {
  title?: string;
  defaultPath?: string;
}): Promise<string | null> {
  if (isTauriRuntime()) {
    const selected = await open({
      directory: true,
      multiple: false,
      title: options?.title,
      defaultPath: options?.defaultPath,
    });
    return typeof selected === 'string' ? selected : null;
  }
  if (import.meta.env.DEV) {
    const mock = await getMock();
    return mock.pickMockFolder(options?.defaultPath);
  }
  return null;
}

export async function pickFile(options?: {
  title?: string;
  defaultPath?: string;
}): Promise<string | null> {
  if (isTauriRuntime()) {
    const selected = await open({
      directory: false,
      multiple: false,
      title: options?.title,
      defaultPath: options?.defaultPath,
    });
    return typeof selected === 'string' ? selected : null;
  }
  if (import.meta.env.DEV) {
    const mock = await getMock();
    return mock.pickMockFile();
  }
  return null;
}

export async function pickSavePath(options?: {
  title?: string;
  defaultPath?: string;
}): Promise<string | null> {
  if (isTauriRuntime()) {
    const selected = await save({
      title: options?.title,
      defaultPath: options?.defaultPath,
    });
    return selected ?? null;
  }
  if (import.meta.env.DEV) {
    return options?.defaultPath ? `D:\\Downloads\\${options.defaultPath}` : 'D:\\Downloads\\copy';
  }
  return null;
}

export async function openExternalUrl(url: string): Promise<void> {
  if (isTauriRuntime()) {
    return invoke<void>('open_external_url', { url });
  }
  if (typeof window !== 'undefined') {
    window.open(url, '_blank', 'noopener,noreferrer');
  }
}

// --- Throttled Tauri Event Subscriptions ---

export async function onAppEvent<T>(
  eventName: string,
  handler: (payload: T) => void,
): Promise<UnlistenFn> {
  if (!isTauriRuntime()) {
    return () => {};
  }
  return listen<T>(eventName, (event) => handler(event.payload));
}

export function onTransfersEvent(handler: (items: TransferItem[]) => void): Promise<UnlistenFn> {
  return onAppEvent<TransferItem[]>(TAURI_EVENTS.transfers, handler);
}

export function onDashboardEvent(handler: (overview: DashboardOverview) => void): Promise<UnlistenFn> {
  return onAppEvent<DashboardOverview>(TAURI_EVENTS.dashboard, handler);
}

export function onConflictEvent(handler: (conflict: SyncConflict) => void): Promise<UnlistenFn> {
  return onAppEvent<SyncConflict>(TAURI_EVENTS.conflict, handler);
}

export function onUpdateEvent(handler: (info: UpdateInfo) => void): Promise<UnlistenFn> {
  return onAppEvent<UpdateInfo>(TAURI_EVENTS.update, handler);
}
