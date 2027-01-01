// DEV-only mock backend loaded dynamically when window.__TAURI_INTERNALS__ is absent.
// Excluded from production Tauri bundles because ipc.ts guards imports with import.meta.env.DEV.

import type {
  AccountSummary,
  ActivityEntry,
  AppSettings,
  BackupSnapshotInfo,
  ChannelSummary,
  CompactReport,
  DashboardOverview,
  DriveInfo,
  Language,
  MirrorStatus,
  OnboardingState,
  OrphanReport,
  SyncConflict,
  SyncFolderMode,
  SyncFolderPair,
  TrashEntry,
  VaultFileEntry,
  VerifyReport,
  VersionEntry,
} from './types';

const DEFAULT_IGNORE_PATTERNS = [
  '~$*',
  '*.tmp',
  '*.part',
  '*.crdownload',
  'Thumbs.db',
  'desktop.ini',
  '.DS_Store',
  '$RECYCLE.BIN/**',
  'System Volume Information/**',
];

const now = () => Date.now();
const GIB = 1024 * 1024 * 1024;
const MIB = 1024 * 1024;

const state = {
  onboardingComplete: true,
  syncRoot: 'D:\\TeleMount',
  dataDir: 'D:\\TeleMountData',
  syncPaused: false,
  qrPolls: 0,
  files: [
    {
      nodeId: '0195a1b0-0001-7000-8000-000000000001',
      name: 'Q4-Financial-Model.xlsx',
      relPath: 'Work\\Finance\\Q4-Financial-Model.xlsx',
      plainSize: 4.2 * MIB,
      updatedAt: now() - 18 * 60_000,
      versionCount: 3,
    },
    {
      nodeId: '0195a1b0-0001-7000-8000-000000000002',
      name: 'Architecture-Notes.md',
      relPath: 'Projects\\TeleMount\\Architecture-Notes.md',
      plainSize: 128 * 1024,
      updatedAt: now() - 2 * 3600_000,
      versionCount: 2,
    },
    {
      nodeId: '0195a1b0-0001-7000-8000-000000000003',
      name: 'Family-DaLat-2026.mp4',
      relPath: 'Photos\\2026\\Family-DaLat-2026.mp4',
      plainSize: 1.48 * GIB,
      updatedAt: now() - 3 * 86400_000,
      versionCount: 1,
    },
  ] as VaultFileEntry[],
  trash: [
    {
      nodeId: '0195a1b0-trash-0001',
      name: 'Old-Installer-v1.exe',
      isDir: false,
      plainSize: 48 * MIB,
      origParentId: null,
      origParentPath: '\\Downloads',
      deletedAt: now() - 2 * 86400_000,
      expiresAt: now() + 28 * 86400_000,
    },
    {
      nodeId: '0195a1b0-trash-0002',
      name: 'Draft-Slides',
      isDir: true,
      plainSize: 16.5 * MIB,
      origParentId: null,
      origParentPath: '\\Work\\Presentations',
      deletedAt: now() - 12 * 86400_000,
      expiresAt: now() + 18 * 86400_000,
    },
  ] as TrashEntry[],
  conflicts: [
    {
      conflictId: '0195a1b0-cf-0001',
      nodeId: '0195a1b0-0001-7000-8000-000000000001',
      fileName: 'Q4-Financial-Model.xlsx',
      localVersionId: 'ver-local-1',
      remoteVersionId: 'ver-remote-2',
      remoteDeviceName: 'Laptop-Work',
      conflictCopyNodeId: '0195a1b0-copy-1',
      detectedAt: now() - 9 * 60_000,
      resolution: 'unresolved',
    },
  ] as SyncConflict[],
  pairs: [
    {
      pairId: 'pair-docs',
      label: 'Documents',
      localPath: 'C:\\Users\\Huy\\Documents',
      remoteRootNodeId: '0195a1b0-dir-docs',
      remoteDisplayPath: '/Computers/Desktop-Main/Documents',
      mode: 'backup_one_way',
      ignorePatterns: [],
      enabled: true,
      lastScanAt: now() - 4 * 60_000,
      lastError: null,
    },
    {
      pairId: 'pair-notes',
      label: 'Obsidian Vault',
      localPath: 'D:\\Notes',
      remoteRootNodeId: '0195a1b0-dir-notes',
      remoteDisplayPath: '/Vault/Notes',
      mode: 'bidirectional',
      ignorePatterns: ['.obsidian/workspace*.json'],
      enabled: true,
      lastScanAt: now() - 60_000,
      lastError: null,
    },
  ] as SyncFolderPair[],
  accounts: [
    {
      accountId: 'acc-primary',
      role: 'primary',
      label: 'Personal Primary',
      phoneHint: '+84 •••• 6789',
      channelId: -1001987654321,
      channelTitle: 'TeleMount Vault',
      enabled: true,
      connected: true,
      createdAt: now() - 30 * 86400_000,
    },
    {
      accountId: 'acc-backup-1',
      role: 'backup',
      label: 'Backup Mirror #1',
      phoneHint: '+84 •••• 4321',
      channelId: -1001223344556,
      channelTitle: 'TM Mirror 01',
      enabled: true,
      connected: true,
      createdAt: now() - 12 * 86400_000,
    },
  ] as AccountSummary[],
  snapshots: [
    {
      tgMsgId: 4820,
      fileName: 'tm2-snap-4819.tm2db',
      watermarkMsgId: 4819,
      cipherSize: 1.8 * MIB,
      createdAt: now() - 6 * 3600_000,
      accountId: 'acc-primary',
    },
    {
      tgMsgId: 4512,
      fileName: 'tm2-snap-4511.tm2db',
      watermarkMsgId: 4511,
      cipherSize: 1.6 * MIB,
      createdAt: now() - 3 * 86400_000,
      accountId: 'acc-primary',
    },
  ] as BackupSnapshotInfo[],
  ignorePatterns: [...DEFAULT_IGNORE_PATTERNS],
  activity: [
    {
      id: 'act-1',
      kind: 'upload',
      title: 'Uploaded Q4-Financial-Model.xlsx',
      detail: '4.2 MiB • Pack #182',
      nodeId: '0195a1b0-0001-7000-8000-000000000001',
      timestamp: now() - 18 * 60_000,
    },
    {
      id: 'act-2',
      kind: 'mirror',
      title: 'Mirrored 14 blobs to Backup Mirror #1',
      detail: 'Server-side forwardMessages (0 B uploaded)',
      nodeId: null,
      timestamp: now() - 25 * 60_000,
    },
    {
      id: 'act-3',
      kind: 'conflict',
      title: 'Conflict copy kept for Q4-Financial-Model.xlsx',
      detail: 'Edited on Laptop-Work',
      nodeId: '0195a1b0-0001-7000-8000-000000000001',
      timestamp: now() - 9 * 60_000,
    },
    {
      id: 'act-4',
      kind: 'backup',
      title: 'Created snapshot tm2-snap-4819.tm2db',
      detail: '1.8 MiB • Watermark #4819',
      nodeId: null,
      timestamp: now() - 6 * 3600_000,
    },
  ] as ActivityEntry[],
  settings: {
    syncRoot: 'D:\\TeleMount',
    dataDir: 'D:\\TeleMountData',
    cacheLimitBytes: 10 * GIB,
    proxyUrl: null,
    uploadThreads: 4,
    upLimitKbps: 0,
    downLimitKbps: 0,
    language: 'en',
    autostart: true,
    autoUpdate: true,
    syncPaused: false,
    deviceId: 'dev-desktop-main',
    deviceName: 'Desktop-Main',
    multiDeviceSyncEnabled: true,
    multiDeviceSyncIntervalSecs: 30,
    vault: {
      smallFileThresholdBytes: 32 * MIB,
      packTargetBytes: 512 * MIB,
      packIdleSecs: 10,
      largePartSizeBytes: GIB,
      compactDeadRatio: 0.4,
      maxVersions: 10,
      versionRetentionDays: 30,
      trashRetentionDays: 30,
      snapshotKeepCount: 5,
      readAheadBytes: 4 * MIB,
    },
  } as AppSettings,
};

const drives: DriveInfo[] = [
  {
    mountPoint: 'C:\\',
    label: 'Windows',
    fileSystem: 'NTFS',
    totalBytes: 256 * GIB,
    freeBytes: 62 * GIB,
    isNtfs: true,
    isSystemDrive: true,
    isRemovable: false,
    recommended: false,
  },
  {
    mountPoint: 'D:\\',
    label: 'Data',
    fileSystem: 'NTFS',
    totalBytes: 1000 * GIB,
    freeBytes: 684 * GIB,
    isNtfs: true,
    isSystemDrive: false,
    isRemovable: false,
    recommended: true,
  },
  {
    mountPoint: 'E:\\',
    label: 'USB Backup',
    fileSystem: 'exFAT',
    totalBytes: 128 * GIB,
    freeBytes: 91 * GIB,
    isNtfs: false,
    isSystemDrive: false,
    isRemovable: true,
    recommended: false,
  },
];

function buildOnboarding(): OnboardingState {
  return {
    step: state.onboardingComplete ? 'complete' : 'storage',
    hasBootstrap: state.onboardingComplete,
    hasSyncRoot: state.onboardingComplete,
    hasDataDir: state.onboardingComplete,
    hasPrimaryAccount: state.onboardingComplete,
    hasChannel: state.onboardingComplete,
    hasVaultKey: state.onboardingComplete,
    detectedSnapshot: state.snapshots[0] ?? null,
    syncRoot: state.syncRoot,
    dataDir: state.dataDir,
    cacheLimitBytes: state.settings.cacheLimitBytes,
    language: state.settings.language,
  };
}

function buildDashboard(): DashboardOverview {
  return {
    syncRoot: state.settings.syncRoot,
    dataDir: state.settings.dataDir,
    syncRootMounted: true,
    syncPaused: state.syncPaused,
    connectedAccounts: state.accounts.filter((a) => a.connected).length,
    totalAccounts: state.accounts.length,
    totalFiles: 1284,
    totalDirs: 142,
    logicalBytes: 86.4 * GIB,
    uploadSpeedBps: state.syncPaused ? 0 : 12.6 * MIB,
    downloadSpeedBps: state.syncPaused ? 0 : 3.4 * MIB,
    activeChannelTitle: state.accounts.find((a) => a.role === 'primary')?.channelTitle ?? null,
    cache: {
      limitBytes: state.settings.cacheLimitBytes,
      hydratedUnpinnedBytes: 3.1 * GIB,
      pinnedBytes: 1.4 * GIB,
      totalOnDiskBytes: 4.5 * GIB,
      cloudOnlyFiles: 1218,
      cachedFiles: 51,
      pinnedFiles: 15,
    },
    syncStatus: {
      deviceId: state.settings.deviceId,
      deviceName: state.settings.deviceName,
      lastWatermarkMsgId: 4819,
      pendingOutboxOps: state.syncPaused ? 3 : 1,
      appliedOpFiles: 128,
      unresolvedConflicts: state.conflicts.filter((c) => c.resolution === 'unresolved').length,
      lastSyncAt: now() - 45_000,
      lastSnapshotAt: state.snapshots[0]?.createdAt ?? null,
      paused: state.syncPaused,
      connected: true,
      lastError: null,
    },
    activeTransfers: state.syncPaused
      ? []
      : [
          {
            id: 'tx-1',
            nodeId: '0195a1b0-0001-7000-8000-000000000003',
            name: 'Project-Backup-2026.tar.zst',
            direction: 'upload',
            status: 'active',
            bytesDone: 412 * MIB,
            bytesTotal: 1024 * MIB,
            speedBps: 12.6 * MIB,
            etaSecs: 49,
            error: null,
            updatedAt: now(),
          },
          {
            id: 'tx-2',
            nodeId: '0195a1b0-0001-7000-8000-000000000001',
            name: 'Q4-Financial-Model.xlsx',
            direction: 'download',
            status: 'active',
            bytesDone: 2.8 * MIB,
            bytesTotal: 4.2 * MIB,
            speedBps: 3.4 * MIB,
            etaSecs: 1,
            error: null,
            updatedAt: now(),
          },
        ],
    recentActivity: state.activity,
    trashCount: state.trash.length,
    floodWait: null,
  };
}

function buildMirrorStatus(): MirrorStatus {
  const primary = state.accounts.find((a) => a.role === 'primary') ?? null;
  return {
    primaryAccountId: primary?.accountId ?? null,
    totalLiveBlobs: 342,
    accounts: state.accounts.map((a) => ({
      accountId: a.accountId,
      label: a.label,
      role: a.role,
      channelTitle: a.channelTitle,
      enabled: a.enabled,
      replicatedBlobs: a.role === 'primary' ? 342 : 338,
      pendingBlobs: a.role === 'primary' ? 0 : 4,
      failedBlobs: 0,
      lastMirroredAt: now() - 25 * 60_000,
      lastError: null,
    })),
  };
}

function mockQrSvg(): string {
  const size = 21;
  let rects = '';
  for (let y = 0; y < size; y++) {
    for (let x = 0; x < size; x++) {
      const finder =
        (x < 7 && y < 7) || (x >= size - 7 && y < 7) || (x < 7 && y >= size - 7);
      const border =
        finder &&
        (x === 0 ||
          y === 0 ||
          x === 6 ||
          y === 6 ||
          x === size - 1 ||
          y === size - 1 ||
          x === size - 7 ||
          y === size - 7 ||
          ((x >= 2 && x <= 4 && y >= 2 && y <= 4) ||
            (x >= size - 5 && x <= size - 3 && y >= 2 && y <= 4) ||
            (x >= 2 && x <= 4 && y >= size - 5 && y <= size - 3)));
      const pseudo = !finder && ((x * 7 + y * 13 + state.qrPolls * 3) % 3 === 0);
      if (border || pseudo) {
        rects += `<rect x="${x + 2}" y="${y + 2}" width="1" height="1" fill="#0f172a"/>`;
      }
    }
  }
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 25 25" width="188" height="188"><rect width="25" height="25" rx="2" fill="#ffffff"/>${rects}</svg>`;
}

export function pickMockFolder(defaultPath?: string): string {
  return defaultPath || 'D:\\SelectedFolder';
}

export function pickMockFile(): string {
  return `${state.syncRoot}\\Work\\Finance\\Q4-Financial-Model.xlsx`;
}

export async function handleMockCommand<T>(
  cmd: string,
  args: Record<string, unknown> = {},
): Promise<T> {
  await new Promise((r) => setTimeout(r, 90));
  switch (cmd) {
    case 'get_app_version':
      return '1.0.0-dev' as T;
    case 'get_onboarding_state':
      return buildOnboarding() as T;
    case 'list_drives':
      return drives as T;
    case 'suggest_storage_paths':
      return {
        syncRoot: 'D:\\TeleMount',
        dataDir: 'D:\\TeleMountData',
        recommendedDrive: 'D:\\',
      } as T;
    case 'validate_storage_path': {
      const p = String(args.path ?? '');
      const isExfat = p.toUpperCase().startsWith('E:');
      return {
        valid: !isExfat && p.length >= 3,
        isNtfs: !isExfat,
        fileSystem: isExfat ? 'exFAT' : 'NTFS',
        freeBytes: isExfat ? 91 * GIB : 684 * GIB,
        message: isExfat ? 'Selected volume is exFAT; NTFS is required for CfApi.' : null,
      } as T;
    }
    case 'save_storage_config':
      state.syncRoot = String(args.syncRoot ?? state.syncRoot);
      state.dataDir = String(args.dataDir ?? state.dataDir);
      state.settings.syncRoot = state.syncRoot;
      state.settings.dataDir = state.dataDir;
      state.settings.cacheLimitBytes = Number(args.cacheLimitBytes ?? state.settings.cacheLimitBytes);
      return { ...buildOnboarding(), step: 'telegram', hasBootstrap: true, hasSyncRoot: true, hasDataDir: true } as T;
    case 'generate_vault_passphrase':
      return 'alpine-delta-quartz-8492-cobalt-ember-3174' as T;
    case 'save_recovery_key_file':
      return undefined as T;
    case 'set_language': {
      const next = (args.language === 'vi' ? 'vi' : 'en') as Language;
      state.settings.language = next;
      return next as T;
    }
    case 'init_new_vault':
    case 'restore_vault_from_snapshot':
      state.onboardingComplete = true;
      return buildOnboarding() as T;
    case 'list_channel_snapshots':
      return state.snapshots as T;
    case 'tg_start_qr_login':
      state.qrPolls = 0;
      return {
        sessionKey: 'mock-qr-session',
        svg: mockQrSvg(),
        expiresAt: now() + 60_000,
        status: 'waiting_qr',
      } as T;
    case 'tg_poll_qr_login':
      state.qrPolls += 1;
      return {
        sessionKey: String(args.sessionKey ?? 'mock-qr-session'),
        step: 'waiting_qr',
        passwordHint: null,
        phoneMasked: null,
        accountLabel: null,
        error: null,
      } as T;
    case 'tg_send_phone_code':
      return {
        sessionKey: 'mock-phone-session',
        step: 'code_sent',
        passwordHint: null,
        phoneMasked: String(args.phone ?? '+84 •••• 6789'),
        accountLabel: null,
        error: null,
      } as T;
    case 'tg_verify_phone_code':
      return {
        sessionKey: String(args.sessionKey ?? ''),
        step: 'password_required',
        passwordHint: 'My favorite mountain',
        phoneMasked: '+84 •••• 6789',
        accountLabel: null,
        error: null,
      } as T;
    case 'tg_verify_2fa_password':
      return {
        sessionKey: String(args.sessionKey ?? ''),
        step: 'authorized',
        passwordHint: null,
        phoneMasked: '+84 •••• 6789',
        accountLabel: 'Huy (Demo)',
        error: null,
      } as T;
    case 'tg_list_channels':
      return [
        {
          channelId: 1987654321,
          accessHash: '7891234567890123456',
          title: 'TeleMount Vault',
          isPrivate: true,
          isMegagroup: false,
          canPost: true,
          hasSnapshot: true,
        },
        {
          channelId: 1555666777,
          accessHash: '-6543210987654321099',
          title: 'Personal Archive',
          isPrivate: true,
          isMegagroup: false,
          canPost: true,
          hasSnapshot: false,
        },
        {
          channelId: 1444333222,
          accessHash: '1234567890123456789',
          title: 'Team Megagroup',
          isPrivate: true,
          isMegagroup: true,
          canPost: true,
          hasSnapshot: false,
        },
        {
          channelId: 1333222111,
          accessHash: '987654321098765432',
          title: 'News Broadcast (Read-only)',
          isPrivate: false,
          isMegagroup: false,
          canPost: false,
          hasSnapshot: false,
        },
      ] as ChannelSummary[] as T;
    case 'tg_create_private_channel':
      return {
        channelId: 1000000000 + Math.floor(Math.random() * 99999),
        accessHash: '5432109876543210123',
        title: String(args.title ?? 'TeleMount Vault'),
        isPrivate: true,
        isMegagroup: false,
        canPost: true,
        hasSnapshot: false,
      } as T;
    case 'tg_select_channel': {
      const created: AccountSummary = {
        accountId: `acc-${Date.now()}`,
        role: 'backup',
        label: String(args.title ?? 'TeleMount Backup'),
        phoneHint: '+84 •••• 6789',
        channelId: Number(args.channelId ?? -1001),
        channelTitle: String(args.title ?? 'TeleMount Vault'),
        enabled: true,
        connected: true,
        createdAt: now(),
      };
      if (state.onboardingComplete) state.accounts.push(created);
      return created as T;
    }
    case 'tg_cancel_auth':
      return undefined as T;
    case 'get_dashboard_overview':
      return buildDashboard() as T;
    case 'set_sync_paused':
      state.syncPaused = Boolean(args.paused);
      state.settings.syncPaused = state.syncPaused;
      return state.syncPaused as T;
    case 'trigger_sync_now':
    case 'open_sync_root':
    case 'sync_all_mirrors':
    case 'trigger_local_sync_pair':
      return undefined as T;
    case 'free_unpinned_cache':
      return { filesDehydrated: 51, bytesFreed: 3.1 * GIB, skippedLocked: 1 } as T;
    case 'list_conflicts':
      return state.conflicts.filter((c) => c.resolution === 'unresolved') as T;
    case 'resolve_conflict': {
      const id = String(args.conflictId ?? '');
      state.conflicts = state.conflicts.map((c) =>
        c.conflictId === id ? { ...c, resolution: (args.resolution as SyncConflict['resolution']) ?? 'kept_both' } : c,
      );
      return undefined as T;
    }
    case 'clear_recent_activity':
      state.activity = [];
      return undefined as T;
    case 'search_vault_files': {
      const q = String(args.query ?? '').toLowerCase();
      return state.files.filter((f) => !q || f.relPath.toLowerCase().includes(q)) as T;
    }
    case 'resolve_node_by_local_path':
      return state.files[0] as T;
    case 'list_file_versions': {
      const nodeId = String(args.nodeId ?? '');
      const f = state.files.find((x) => x.nodeId === nodeId) ?? state.files[0];
      const versions: VersionEntry[] = [
        {
          versionId: 'v-3',
          nodeId: f.nodeId,
          name: f.name,
          plainSize: f.plainSize,
          mtime: f.updatedAt,
          createdAt: f.updatedAt,
          deviceId: state.settings.deviceId,
          deviceName: 'Desktop-Main',
          isCurrent: true,
        },
        {
          versionId: 'v-2',
          nodeId: f.nodeId,
          name: f.name,
          plainSize: Math.max(1024, Math.round(f.plainSize * 0.94)),
          mtime: f.updatedAt - 3600_000 * 5,
          createdAt: f.updatedAt - 3600_000 * 5,
          deviceId: 'dev-laptop',
          deviceName: 'Laptop-Work',
          isCurrent: false,
        },
        {
          versionId: 'v-1',
          nodeId: f.nodeId,
          name: f.name,
          plainSize: Math.max(1024, Math.round(f.plainSize * 0.81)),
          mtime: f.updatedAt - 86400_000 * 3,
          createdAt: f.updatedAt - 86400_000 * 3,
          deviceId: state.settings.deviceId,
          deviceName: 'Desktop-Main',
          isCurrent: false,
        },
      ];
      return versions as T;
    }
    case 'restore_file_version':
    case 'save_version_copy':
      return undefined as T;
    case 'list_trash': {
      const q = String(args.query ?? '').toLowerCase();
      return state.trash.filter((t) => !q || t.name.toLowerCase().includes(q) || t.origParentPath.toLowerCase().includes(q)) as T;
    }
    case 'restore_trash_item':
    case 'delete_trash_item': {
      const id = String(args.nodeId ?? '');
      state.trash = state.trash.filter((t) => t.nodeId !== id);
      return undefined as T;
    }
    case 'empty_trash': {
      const count = state.trash.length;
      state.trash = [];
      return count as T;
    }
    case 'list_local_sync_pairs':
      return state.pairs as T;
    case 'add_local_sync_pair': {
      const p: SyncFolderPair = {
        pairId: `pair-${Date.now()}`,
        label: String(args.label ?? 'Folder'),
        localPath: String(args.localPath ?? ''),
        remoteRootNodeId: `dir-${Date.now()}`,
        remoteDisplayPath: String(args.remoteDisplayPath ?? '/Computers/Desktop'),
        mode: (args.mode as SyncFolderMode) ?? 'backup_one_way',
        ignorePatterns: Array.isArray(args.ignorePatterns) ? (args.ignorePatterns as string[]) : [],
        enabled: true,
        lastScanAt: null,
        lastError: null,
      };
      state.pairs.push(p);
      return p as T;
    }
    case 'update_local_sync_pair': {
      const updated = args.pair as SyncFolderPair;
      state.pairs = state.pairs.map((p) => (p.pairId === updated.pairId ? updated : p));
      return updated as T;
    }
    case 'remove_local_sync_pair':
      state.pairs = state.pairs.filter((p) => p.pairId !== String(args.pairId ?? ''));
      return undefined as T;
    case 'get_default_ignore_patterns':
      return [...state.ignorePatterns] as T;
    case 'reset_default_ignore_patterns':
      state.ignorePatterns = [...DEFAULT_IGNORE_PATTERNS];
      return [...state.ignorePatterns] as T;
    case 'save_global_ignore_patterns':
      state.ignorePatterns = (args.patterns as string[]) ?? state.ignorePatterns;
      return state.ignorePatterns as T;
    case 'list_accounts':
      return state.accounts as T;
    case 'get_mirror_status':
      return buildMirrorStatus() as T;
    case 'promote_backup_account': {
      const id = String(args.accountId ?? '');
      state.accounts = state.accounts.map((a) => ({
        ...a,
        role: a.accountId === id ? 'primary' : 'backup',
      }));
      return buildMirrorStatus() as T;
    }
    case 'remove_account': {
      const id = String(args.accountId ?? '');
      state.accounts = state.accounts.filter((a) => a.accountId !== id);
      return buildMirrorStatus() as T;
    }
    case 'create_backup_snapshot': {
      const snap: BackupSnapshotInfo = {
        tgMsgId: 4821 + state.snapshots.length,
        fileName: `tm2-snap-${4820 + state.snapshots.length}.tm2db`,
        watermarkMsgId: 4820 + state.snapshots.length,
        cipherSize: 1.85 * MIB,
        createdAt: now(),
        accountId: state.accounts.find((a) => a.role === 'primary')?.accountId ?? null,
      };
      state.snapshots.unshift(snap);
      return snap as T;
    }
    case 'compact_packs':
      return {
        packsScanned: 12,
        packsCompacted: 2,
        deadBytesReclaimed: 318 * MIB,
        newPacksCreated: 1,
        durationMs: 2480,
        completedAt: now(),
      } as CompactReport as T;
    case 'scan_orphans':
      return {
        orphanBlobs: 3,
        orphanBlobBytes: 64 * MIB,
        unreferencedVersions: 7,
        stalePendingPacks: 1,
        stalePendingPackBytes: 12 * MIB,
        queuedTgDeletes: 3,
        cleaned: false,
        scannedAt: now(),
      } as OrphanReport as T;
    case 'clean_orphans':
      return {
        orphanBlobs: 3,
        orphanBlobBytes: 64 * MIB,
        unreferencedVersions: 7,
        stalePendingPacks: 1,
        stalePendingPackBytes: 12 * MIB,
        queuedTgDeletes: 3,
        cleaned: true,
        scannedAt: now(),
      } as OrphanReport as T;
    case 'verify_vault':
      return {
        checkedBlobs: 342,
        missingBlobs: 0,
        corruptBlobs: 0,
        missingReplicas: 4,
        danglingExtents: 0,
        ok: true,
        issues: [],
        verifiedAt: now(),
      } as VerifyReport as T;
    case 'get_settings':
      return state.settings as T;
    case 'save_settings':
      state.settings = args.settings as AppSettings;
      state.syncRoot = state.settings.syncRoot;
      state.dataDir = state.settings.dataDir;
      return state.settings as T;
    case 'validate_proxy': {
      const url = (args.proxyUrl as string | null) ?? '';
      if (!url) return { valid: true, scheme: null, message: null } as T;
      const valid = /^(socks5h?):\/\/.+/i.test(url);
      return {
        valid,
        scheme: valid ? url.split('://')[0].toLowerCase() : null,
        message: valid ? null : 'Use socks5://host:port or socks5h://host:port.',
      } as T;
    }
    case 'get_latest_update':
      return null as T;
    case 'check_for_updates':
      return {
        currentVersion: '1.0.0-dev',
        latestVersion: '1.0.0-dev',
        updateAvailable: false,
        releaseNotes: null,
        publishedAt: null,
        checkedAt: now(),
      } as T;
    case 'install_update':
      return undefined as T;
    default:
      throw new Error(`Unknown mock command: ${cmd}`);
  }
}
