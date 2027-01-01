// TypeScript mirrors of crates/tm-core IPC DTOs (camelCase JSON)
// plus typed Tauri command payloads shared with tm-app.

export type NodeId = string;
export type VersionId = string;
export type BlobId = string;
export type AccountId = string;
export type DeviceId = string;
export type SyncPairId = string;
export type ConflictId = string;

export type Language = 'en' | 'vi';
export type ThemeMode = 'auto' | 'light' | 'dark';
export type TabId = 'overview' | 'versionsTrash' | 'localSync' | 'accountsBackup' | 'settings';
export type AccountRole = 'primary' | 'backup';
export type SyncFolderMode = 'backup_one_way' | 'bidirectional';
export type ConflictResolution = 'unresolved' | 'kept_both' | 'kept_local' | 'kept_remote';

export interface IpcError {
  code: string;
  message: string;
  retryAfterSecs: number | null;
}

export type OnboardingStep = 'storage' | 'telegram' | 'vault' | 'complete';

export interface BackupSnapshotInfo {
  tgMsgId: number;
  fileName: string;
  watermarkMsgId: number;
  cipherSize: number;
  createdAt: number;
  accountId: AccountId | null;
}

export interface OnboardingState {
  step: OnboardingStep;
  hasBootstrap: boolean;
  hasSyncRoot: boolean;
  hasDataDir: boolean;
  hasPrimaryAccount: boolean;
  hasChannel: boolean;
  hasVaultKey: boolean;
  detectedSnapshot: BackupSnapshotInfo | null;
  syncRoot: string | null;
  dataDir: string | null;
  cacheLimitBytes: number;
  language: Language;
}

export type TransferDirection = 'upload' | 'download' | 'mirror' | 'compact';
export type TransferStatus = 'queued' | 'active' | 'paused' | 'completed' | 'failed';

export interface TransferItem {
  id: string;
  nodeId: NodeId | null;
  name: string;
  direction: TransferDirection;
  status: TransferStatus;
  bytesDone: number;
  bytesTotal: number;
  speedBps: number;
  etaSecs: number | null;
  error: string | null;
  updatedAt: number;
}

export type ActivityKind =
  | 'upload'
  | 'download'
  | 'delete'
  | 'restore'
  | 'conflict'
  | 'mirror'
  | 'sync'
  | 'backup'
  | 'maintenance'
  | 'error';

export interface ActivityEntry {
  id: string;
  kind: ActivityKind;
  title: string;
  detail: string | null;
  nodeId: NodeId | null;
  timestamp: number;
}

export interface CacheUsageSummary {
  limitBytes: number;
  hydratedUnpinnedBytes: number;
  pinnedBytes: number;
  totalOnDiskBytes: number;
  cloudOnlyFiles: number;
  cachedFiles: number;
  pinnedFiles: number;
}

export interface SyncStatus {
  deviceId: DeviceId;
  deviceName: string;
  lastWatermarkMsgId: number;
  pendingOutboxOps: number;
  appliedOpFiles: number;
  unresolvedConflicts: number;
  lastSyncAt: number | null;
  lastSnapshotAt: number | null;
  paused: boolean;
  connected: boolean;
  lastError: string | null;
}

export interface SyncConflict {
  conflictId: ConflictId;
  nodeId: NodeId;
  fileName: string;
  localVersionId: VersionId;
  remoteVersionId: VersionId;
  remoteDeviceName: string;
  conflictCopyNodeId: NodeId | null;
  detectedAt: number;
  resolution: ConflictResolution;
}

export interface FloodWaitInfo {
  secondsRemaining: number;
  reason: string | null;
  occurredAt: number;
}

export interface DashboardOverview {
  syncRoot: string;
  dataDir: string;
  syncRootMounted: boolean;
  syncPaused: boolean;
  connectedAccounts: number;
  totalAccounts: number;
  totalFiles: number;
  totalDirs: number;
  logicalBytes: number;
  uploadSpeedBps: number;
  downloadSpeedBps: number;
  cache: CacheUsageSummary;
  syncStatus: SyncStatus;
  activeTransfers: TransferItem[];
  recentActivity: ActivityEntry[];
  trashCount: number;
  activeChannelTitle?: string | null;
  floodWait?: FloodWaitInfo | null;
}

export interface VersionEntry {
  versionId: VersionId;
  nodeId: NodeId;
  name: string;
  plainSize: number;
  mtime: number;
  createdAt: number;
  deviceId: DeviceId;
  deviceName: string;
  isCurrent: boolean;
}

export interface VaultFileEntry {
  nodeId: NodeId;
  name: string;
  relPath: string;
  plainSize: number;
  updatedAt: number;
  versionCount: number;
}

export interface TrashEntry {
  nodeId: NodeId;
  name: string;
  isDir: boolean;
  plainSize: number;
  origParentId: NodeId | null;
  origParentPath: string;
  deletedAt: number;
  expiresAt: number;
}

export interface OrphanReport {
  orphanBlobs: number;
  orphanBlobBytes: number;
  unreferencedVersions: number;
  stalePendingPacks: number;
  stalePendingPackBytes: number;
  queuedTgDeletes: number;
  cleaned: boolean;
  scannedAt: number;
}

export interface VerifyReport {
  checkedBlobs: number;
  missingBlobs: number;
  corruptBlobs: number;
  missingReplicas: number;
  danglingExtents: number;
  ok: boolean;
  issues: string[];
  verifiedAt: number;
}

export interface CompactReport {
  packsScanned: number;
  packsCompacted: number;
  deadBytesReclaimed: number;
  newPacksCreated: number;
  durationMs: number;
  completedAt: number;
}

export interface AccountMirrorEntry {
  accountId: AccountId;
  label: string;
  role: AccountRole;
  channelTitle: string;
  enabled: boolean;
  replicatedBlobs: number;
  pendingBlobs: number;
  failedBlobs: number;
  lastMirroredAt: number | null;
  lastError: string | null;
}

export interface MirrorStatus {
  primaryAccountId: AccountId | null;
  totalLiveBlobs: number;
  accounts: AccountMirrorEntry[];
}

export interface DriveInfo {
  mountPoint: string;
  label: string;
  fileSystem: string;
  totalBytes: number;
  freeBytes: number;
  isNtfs: boolean;
  isSystemDrive: boolean;
  isRemovable: boolean;
  recommended: boolean;
}

export interface SyncFolderPair {
  pairId: SyncPairId;
  label: string;
  localPath: string;
  remoteRootNodeId: NodeId;
  remoteDisplayPath: string;
  mode: SyncFolderMode;
  ignorePatterns: string[];
  enabled: boolean;
  lastScanAt: number | null;
  lastError: string | null;
}

export interface VaultSettings {
  smallFileThresholdBytes: number;
  packTargetBytes: number;
  packIdleSecs: number;
  largePartSizeBytes: number;
  compactDeadRatio: number;
  maxVersions: number;
  versionRetentionDays: number;
  trashRetentionDays: number;
  snapshotKeepCount: number;
  readAheadBytes: number;
}

export interface LocalConfig {
  syncRoot: string;
  dataDir: string;
  cacheLimitBytes: number;
  proxyUrl: string | null;
  uploadThreads: number;
  upLimitKbps: number;
  downLimitKbps: number;
  language: Language;
  autostart: boolean;
  autoUpdate: boolean;
  syncPaused: boolean;
  deviceId: DeviceId;
  deviceName: string;
  vault: VaultSettings;
}

// --- Additional command DTOs for tm-app UI workflows ---

export interface SuggestedStoragePaths {
  syncRoot: string;
  dataDir: string;
  recommendedDrive: string;
}

export interface StorageValidationResult {
  valid: boolean;
  isNtfs: boolean;
  fileSystem: string;
  freeBytes: number;
  message: string | null;
}

export interface QrLoginState {
  sessionKey: string;
  svg: string;
  expiresAt: number;
  status: TgAuthStep;
}

export type TgAuthStep =
  | 'waiting_qr'
  | 'code_sent'
  | 'password_required'
  | 'authorized'
  | 'expired'
  | 'failed';

export interface TgAuthStatus {
  sessionKey: string;
  step: TgAuthStep;
  passwordHint: string | null;
  phoneMasked: string | null;
  accountLabel: string | null;
  error: string | null;
}

export interface ChannelSummary {
  channelId: number;
  accessHash: string;
  title: string;
  isPrivate: boolean;
  isMegagroup: boolean;
  canPost: boolean;
  hasSnapshot: boolean;
}

export interface AccountSummary {
  accountId: AccountId;
  role: AccountRole;
  label: string;
  phoneHint: string | null;
  channelId: number;
  channelTitle: string;
  enabled: boolean;
  connected: boolean;
  createdAt: number;
}

export interface FreeCacheResult {
  filesDehydrated: number;
  bytesFreed: number;
  skippedLocked: number;
}

export interface AppSettings extends LocalConfig {
  multiDeviceSyncEnabled: boolean;
  multiDeviceSyncIntervalSecs: number;
}

export interface ProxyValidationResult {
  valid: boolean;
  scheme: string | null;
  message: string | null;
}

export interface UpdateInfo {
  currentVersion: string;
  latestVersion: string | null;
  updateAvailable: boolean;
  releaseNotes: string | null;
  publishedAt: string | null;
  checkedAt: number;
  configured?: boolean;
  error?: string | null;
}

export interface AddSyncPairRequest {
  label: string;
  localPath: string;
  remoteDisplayPath: string;
  mode: SyncFolderMode;
  ignorePatterns: string[];
}
