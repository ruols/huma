import {
  type KeyboardEvent as ReactKeyboardEvent,
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { IconAlert, IconPlus, IconX } from "./components/Icons.tsx";
import {
  OnboardingModal,
  type OnboardingFinishOptions,
} from "./components/OnboardingModal.tsx";
import { Sidebar } from "./components/Sidebar.tsx";
import { TitleBar } from "./components/TitleBar.tsx";
import { Toast, type ToastMessage } from "./components/Toast.tsx";
import { UpdateModal } from "./components/UpdateModal.tsx";
import { V1MigrationModal } from "./components/V1MigrationModal.tsx";
import { filterConnectedAgents } from "./lib/agent-icons-data.ts";
import { getHarnessMeta, getTranslations } from "./lib/i18n.ts";
import { formatIpcError, humaApi, subscribeEvent } from "./lib/ipc.ts";
import {
  isPermissionDeniedError,
  shouldAutoRefreshPermissionsOnFocus,
  shouldGateStartupScan,
  shouldShowPermissionBanner,
  summarizeDirectoryAudit,
} from "./lib/permissions-helper.ts";
import {
  extractSyncOutcomeCounts,
  fetchRemoteQuotaCached,
  getCachedRemoteQuotasSnapshot,
  invalidateCachedRemoteQuota,
  isDaemonPulling,
  isQuotaSupportedRemote,
  setCachedRemoteQuota,
} from "./lib/quota-helpers.ts";
import type { SessionDeviceFilter } from "./lib/session-helpers.ts";
import { persistThemePreference, readInitialTheme } from "./lib/tauri.ts";
import type {
  AppBootstrap,
  AutoMirrorMode,
  AutoMirrorProgressEvent,
  AutoMirrorRunReport,
  AutostartStatus,
  ClearAutoMirrorReport,
  ConfigPatch,
  ConfiguredRemote,
  DaemonStatusReport,
  DesktopUpdateState,
  DetectedHarnessInfo,
  GitLogEntry,
  GitRefsResult,
  HarnessType,
  HumaConfig,
  LanguagePreference,
  ListSessionsResult,
  Locale,
  NavNavigateEvent,
  NavView,
  PermissionPane,
  PermissionsStatusReport,
  RemoteQuotaReport,
  SessionSummary,
  SettingsTab,
  StatusReport,
  TailscalePeerSyncProgress,
  TailscaleStatusReport,
  ThemePreference,
  ToolAvailability,
  V1MigrationReport,
  V1MigrationStatus,
} from "./lib/types.ts";
import {
  AgentsView,
  formatClearAutoMirrorToast,
  resolveAutoMirrorMode,
} from "./views/AgentsView.tsx";
import { HistoryView } from "./views/HistoryView.tsx";
import { OverviewView } from "./views/OverviewView.tsx";
import { RemotesView } from "./views/RemotesView.tsx";
import {
  buildUnifiedSessions,
  SessionsView,
  type UnifiedSessionRow,
} from "./views/SessionsView.tsx";
import { SettingsView } from "./views/SettingsView.tsx";
import { TailscaleView } from "./views/TailscaleView.tsx";

const HARNESS_CACHE_TTL_MS = 30_000;
const DEFAULT_TOAST_DURATION_MS = 3400;
const ERROR_TOAST_DURATION_MS = 6800;
const NAV_SHORTCUT_ORDER: readonly NavView[] = [
  "overview",
  "sessions",
  "agents",
  "remotes",
  "settings",
];

function isEditableEventTarget(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false;
  const tag = target.tagName;
  if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") return true;
  return target.isContentEditable;
}

const VALID_NAV_VIEWS: ReadonlySet<NavView> = new Set([
  "overview",
  "agents",
  "sessions",
  "history",
  "remotes",
  "tailscale",
  "settings",
]);

const VALID_SETTINGS_TABS: ReadonlySet<SettingsTab> = new Set([
  "general",
  "daemon",
  "agents",
  "permissions",
  "updates",
]);

function readInitialUrlIntent(): {
  view: NavView;
  settingsTab: SettingsTab;
  openUpdateModal: boolean;
} {
  if (typeof window === "undefined") {
    return { view: "overview", settingsTab: "general", openUpdateModal: false };
  }
  try {
    const searchParams = new URLSearchParams(window.location.search);
    const rawHash = window.location.hash.replace(/^#/, "");
    const [hashPath, hashQuery] = rawHash.split("?");
    const hashParams = new URLSearchParams(hashQuery ?? "");
    const openUpdateModal =
      searchParams.get("update") === "1" || hashParams.get("update") === "1";
    const rawView = searchParams.get("view") || hashPath || "";
    const view: NavView = VALID_NAV_VIEWS.has(rawView as NavView)
      ? (rawView as NavView)
      : openUpdateModal
        ? "settings"
        : "overview";
    const rawTab = searchParams.get("tab") || hashParams.get("tab") || "";
    const settingsTab: SettingsTab = VALID_SETTINGS_TABS.has(rawTab as SettingsTab)
      ? (rawTab as SettingsTab)
      : openUpdateModal
        ? "updates"
        : "general";
    return { view, settingsTab, openUpdateModal };
  } catch {
    return { view: "overview", settingsTab: "general", openUpdateModal: false };
  }
}

export function App() {
  const initialIntent = useMemo(() => readInitialUrlIntent(), []);
  const [nav, setNav] = useState<NavView>(initialIntent.view);
  const [settingsTab, setSettingsTab] = useState<SettingsTab>(initialIntent.settingsTab);
  const [sidebarCollapsed, setSidebarCollapsed] = useState(false);
  const [theme, setTheme] = useState<ThemePreference>(readInitialTheme);

  const [bootstrap, setBootstrap] = useState<AppBootstrap | null>(null);
  const [locale, setLocale] = useState<Locale>("zh-CN");
  const [languagePref, setLanguagePref] = useState<LanguagePreference>("auto");

  const [config, setConfig] = useState<HumaConfig | null>(null);
  const [status, setStatus] = useState<StatusReport | null>(null);
  const [harnesses, setHarnesses] = useState<DetectedHarnessInfo[]>([]);
  const [mirrorProgressByHarness, setMirrorProgressByHarness] = useState<
    Partial<Record<HarnessType, AutoMirrorProgressEvent>>
  >({});
  const [daemon, setDaemon] = useState<DaemonStatusReport | null>(null);
  const [autostart, setAutostart] = useState<AutostartStatus | null>(null);
  const [sessionsData, setSessionsData] = useState<ListSessionsResult | null>(null);
  const [gitRefs, setGitRefs] = useState<GitRefsResult | null>(null);
  const [commits, setCommits] = useState<GitLogEntry[]>([]);
  const [hasMoreCommits, setHasMoreCommits] = useState(false);
  const [remotes, setRemotes] = useState<ConfiguredRemote[]>([]);
  const [tailscaleStatus, setTailscaleStatus] = useState<TailscaleStatusReport | null>(null);
  const [tailscaleSyncProgress, setTailscaleSyncProgress] =
    useState<TailscalePeerSyncProgress | null>(null);
  const [remoteQuotas, setRemoteQuotas] = useState<Record<string, RemoteQuotaReport>>(() =>
    getCachedRemoteQuotasSnapshot(),
  );
  const [tools, setTools] = useState<ToolAvailability | null>(null);
  const [updateState, setUpdateState] = useState<DesktopUpdateState | null>(null);
  const [permissions, setPermissions] = useState<PermissionsStatusReport | null>(null);
  const [migrationStatus, setMigrationStatus] = useState<V1MigrationStatus | null>(null);

  // Cross-view selection & modal state
  const [selectedAgent, setSelectedAgent] = useState<HarnessType | "all">("all");
  const [selectedDeviceFilter, setSelectedDeviceFilter] = useState<SessionDeviceFilter>("all");
  const [selectedSessionKey, setSelectedSessionKey] = useState<string | null>(null);
  const [selectedCommitSha, setSelectedCommitSha] = useState<string | null>(null);
  const [updateModalOpen, setUpdateModalOpen] = useState(initialIntent.openUpdateModal);
  const [onboardingOpen, setOnboardingOpen] = useState(false);
  const [migrationModalOpen, setMigrationModalOpen] = useState(false);
  const [permissionBannerDismissed, setPermissionBannerDismissed] = useState(false);
  const [runtimePermissionDenied, setRuntimePermissionDenied] = useState(false);
  const [refreshToken, setRefreshToken] = useState(0);

  // Busy flags
  const [initializing, setInitializing] = useState(false);
  const [checkingPermissions, setCheckingPermissions] = useState(false);
  const [syncing, setSyncing] = useState(false);
  const [syncingRemoteName, setSyncingRemoteName] = useState<string | null>(null);
  const [pulling, setPulling] = useState(false);
  const [pullingRemoteName, setPullingRemoteName] = useState<string | null>(null);
  const [snapshotting, setSnapshotting] = useState(false);
  const [daemonOp, setDaemonOp] = useState(false);
  const [gitBusyOp, setGitBusyOp] = useState<string | null>(null);

  // Toast feedback
  const [toast, setToast] = useState<ToastMessage | null>(null);
  const toastTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const refreshSeqRef = useRef(0);
  const inFlightRefreshRef = useRef<Map<boolean, Promise<void>>>(new Map());
  const inFlightLiveOverlayRef = useRef<Promise<void> | null>(null);
  const harnessesCacheRef = useRef<{ value: DetectedHarnessInfo[]; fetchedAt: number } | null>(
    null,
  );
  const inFlightHarnessesRef = useRef<Promise<DetectedHarnessInfo[]> | null>(null);
  const harnessesSeqRef = useRef(0);

  const tr = useMemo(() => getTranslations(locale), [locale]);
  const trRef = useRef(tr);
  trRef.current = tr;
  const updateStateRef = useRef<DesktopUpdateState | null>(null);
  updateStateRef.current = updateState;
  const inFlightNavUpdateSyncRef = useRef(false);

  const refreshPermissions = useCallback(async (): Promise<PermissionsStatusReport | null> => {
    setCheckingPermissions(true);
    try {
      const report = await humaApi.getPermissionsStatus();
      setPermissions(report);
      if (!report.anyDirectoryDenied) {
        setRuntimePermissionDenied(false);
      }
      return report;
    } catch {
      return null;
    } finally {
      setCheckingPermissions(false);
    }
  }, []);

  const dismissToast = useCallback(() => {
    if (toastTimerRef.current) {
      clearTimeout(toastTimerRef.current);
      toastTimerRef.current = null;
    }
    setToast(null);
  }, []);

  const notify = useCallback(
    (text: string, tone: "info" | "success" | "error" = "info") => {
      let displayText = text;
      if (tone === "error" && isPermissionDeniedError(text)) {
        setRuntimePermissionDenied(true);
        setPermissionBannerDismissed(false);
        void refreshPermissions();
        displayText = trRef.current.permissions.deniedToast;
      }
      setToast({ id: Date.now(), text: displayText, tone });
      if (toastTimerRef.current) clearTimeout(toastTimerRef.current);
      const durationMs =
        tone === "error" ? ERROR_TOAST_DURATION_MS : DEFAULT_TOAST_DURATION_MS;
      toastTimerRef.current = setTimeout(() => {
        toastTimerRef.current = null;
        setToast(null);
      }, durationMs);
    },
    [refreshPermissions],
  );

  const notifyError = useCallback(
    (err: unknown) => {
      if (isPermissionDeniedError(err)) {
        setRuntimePermissionDenied(true);
        setPermissionBannerDismissed(false);
        void refreshPermissions();
        notify(trRef.current.permissions.deniedToast, "error");
        return;
      }
      notify(formatIpcError(err), "error");
    },
    [notify, refreshPermissions],
  );

  // Apply theme attribute to document root & sync native macOS vibrancy appearance
  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    persistThemePreference(theme);
    void humaApi.setPopoverAppearance(theme).catch(() => {});
  }, [theme]);

  useEffect(() => {
    document.documentElement.lang = locale;
  }, [locale]);

  const flagPermissionError = useCallback((err: unknown) => {
    if (isPermissionDeniedError(err)) {
      setRuntimePermissionDenied(true);
      setPermissionBannerDismissed(false);
    }
  }, []);

  const fetchHarnesses = useCallback(
    async (options?: { force?: boolean }): Promise<DetectedHarnessInfo[]> => {
      const force = Boolean(options?.force);
      if (!force) {
        const cached = harnessesCacheRef.current;
        if (cached && Date.now() - cached.fetchedAt < HARNESS_CACHE_TTL_MS) {
          setHarnesses(cached.value);
          return cached.value;
        }
        if (inFlightHarnessesRef.current) {
          return inFlightHarnessesRef.current;
        }
      }

      const seq = ++harnessesSeqRef.current;
      const promise = humaApi
        .detectHarnesses()
        .then((res) => {
          if (harnessesSeqRef.current === seq) {
            harnessesCacheRef.current = { value: res.harnesses, fetchedAt: Date.now() };
            setHarnesses(res.harnesses);
          }
          return res.harnesses;
        })
        .finally(() => {
          if (inFlightHarnessesRef.current === promise) {
            inFlightHarnessesRef.current = null;
          }
        });
      inFlightHarnessesRef.current = promise;
      return promise;
    },
    [],
  );

  const refreshGitAndSessions = useCallback(
    async (options?: { includeLive?: boolean }) => {
      const includeLive = options?.includeLive ?? false;
      const existing = inFlightRefreshRef.current.get(includeLive);
      if (existing) {
        return existing;
      }

      const seq = ++refreshSeqRef.current;

      // Fire each independent IPC call progressively without a blocking barrier
      // so the UI paints immediately (<30ms) as each pure-Rust reader resolves.
      const promise = (async () => {
        const tasks = [
          humaApi
            .getStatus({ includeLive })
            .then((st) => {
              if (refreshSeqRef.current === seq) setStatus(st);
            })
            .catch(flagPermissionError),
          humaApi
            .listSessions({ includeLive })
            .then((sess) => {
              if (refreshSeqRef.current === seq) setSessionsData(sess);
            })
            .catch(flagPermissionError),
          humaApi
            .gitListRefs()
            .then((refs) => {
              if (refreshSeqRef.current === seq) setGitRefs(refs);
            })
            .catch(flagPermissionError),
          humaApi
            .gitLog({ limit: 160, all: true })
            .then((log) => {
              if (refreshSeqRef.current === seq) {
                setCommits(log.entries);
                setHasMoreCommits(log.hasMore);
              }
            })
            .catch(flagPermissionError),
        ];

        await Promise.allSettled(tasks);
        if (refreshSeqRef.current === seq) {
          setRefreshToken((n) => n + 1);
        }
      })().finally(() => {
        if (inFlightRefreshRef.current.get(includeLive) === promise) {
          inFlightRefreshRef.current.delete(includeLive);
        }
      });

      inFlightRefreshRef.current.set(includeLive, promise);
      return promise;
    },
    [flagPermissionError],
  );

  // Explicit non-blocking background live-session overlay used ONLY after user-triggered
  // Sync Now / Snapshot Now so heavy live harness discovery never blocks interactive state.
  const refreshLiveOverlayInBackground = useCallback(() => {
    if (inFlightLiveOverlayRef.current) {
      return;
    }
    const seq = ++refreshSeqRef.current;
    const promise = Promise.allSettled([
      humaApi
        .getStatus({ includeLive: true })
        .then((st) => {
          if (refreshSeqRef.current === seq) setStatus(st);
        })
        .catch(flagPermissionError),
      humaApi
        .listSessions({ includeLive: true })
        .then((sess) => {
          if (refreshSeqRef.current === seq) setSessionsData(sess);
        })
        .catch(flagPermissionError),
    ])
      .then(() => undefined)
      .finally(() => {
        if (inFlightLiveOverlayRef.current === promise) {
          inFlightLiveOverlayRef.current = null;
        }
      });
    inFlightLiveOverlayRef.current = promise;
  }, [flagPermissionError]);

  const refreshRemoteQuota = useCallback(
    async (remoteName: string, options?: { forceRefresh?: boolean }) => {
      try {
        const { report } = await fetchRemoteQuotaCached(
          remoteName,
          (name, opts) => humaApi.getRemoteQuota(name, opts),
          { forceRefresh: options?.forceRefresh },
        );
        setRemoteQuotas((prev) => ({ ...prev, [remoteName]: report }));
      } catch {
        // Non-fatal; UI continues cleanly without blocking
      }
    },
    [],
  );

  const refreshDefaultRemoteQuota = useCallback(
    async (
      remoteList: ConfiguredRemote[],
      defaultName?: string | null,
      options?: { forceRefresh?: boolean },
    ) => {
      const target =
        remoteList.find((r) => r.isDefault) ??
        (defaultName ? remoteList.find((r) => r.name === defaultName) : undefined) ??
        remoteList[0] ??
        null;
      if (!target || !isQuotaSupportedRemote(target)) {
        return;
      }
      await refreshRemoteQuota(target.name, options);
    },
    [refreshRemoteQuota],
  );

  const refreshRemotes = useCallback(async () => {
    const res = await humaApi.listRemotes();
    setRemotes(res.remotes);
    const activeNames = new Set(res.remotes.map((r) => r.name));
    setRemoteQuotas((prev) => {
      let changed = false;
      const next: Record<string, RemoteQuotaReport> = {};
      for (const [k, v] of Object.entries(prev)) {
        if (activeNames.has(k)) {
          next[k] = v;
        } else {
          changed = true;
          invalidateCachedRemoteQuota(k);
        }
      }
      return changed ? next : prev;
    });
    void refreshDefaultRemoteQuota(res.remotes, res.defaultRemote);
  }, [refreshDefaultRemoteQuota]);

  const loadAll = useCallback(async () => {
    try {
      const boot = await humaApi.getAppBootstrap();
      setBootstrap(boot);
      setLocale(boot.locale);
      setLanguagePref(boot.savedLanguage ?? "auto");

      // Zero cold scanning on first launch before onboarding completes
      if (shouldGateStartupScan(boot)) {
        setOnboardingOpen(true);
        const gatedTasks: Promise<unknown>[] = [
          humaApi.getPermissionsStatus().then(setPermissions).catch(() => {}),
          boot.initialized
            ? humaApi.getConfig().then(setConfig).catch(() => {})
            : Promise.resolve(),
          humaApi.getAutostartStatus().then(setAutostart).catch(() => {}),
          humaApi.updateGetState().then(setUpdateState).catch(() => {}),
          humaApi
            .listRemotes()
            .then((res) => setRemotes(res.remotes))
            .catch(() => {}),
        ];
        await Promise.allSettled(gatedTasks);
        return;
      }

      setOnboardingOpen(false);
      if (boot.migrationPromptNeeded) {
        setMigrationModalOpen(true);
      }
      // Fire every independent IPC call concurrently and update each slice immediately
      // on resolution (no single Promise.allSettled barrier blocking initial paint).
      const progressiveTasks: Promise<unknown>[] = [
        humaApi.getPermissionsStatus().then(setPermissions).catch(() => {}),
        humaApi.getConfig().then(setConfig).catch(() => {}),
        fetchHarnesses().catch(() => {}),
        humaApi.getDaemonStatus().then(setDaemon).catch(() => {}),
        humaApi.getAutostartStatus().then(setAutostart).catch(() => {}),
        humaApi
          .listRemotes()
          .then((res) => {
            setRemotes(res.remotes);
            if (boot.initialized) {
              void refreshDefaultRemoteQuota(res.remotes, res.defaultRemote);
            }
          })
          .catch(() => {}),
        humaApi.checkToolAvailability().then(setTools).catch(() => {}),
        humaApi.updateGetState().then(setUpdateState).catch(() => {}),
        humaApi.getV1MigrationStatus().then(setMigrationStatus).catch(() => {}),
      ];

      if (boot.initialized) {
        progressiveTasks.push(refreshGitAndSessions({ includeLive: false }));
      }

      await Promise.allSettled(progressiveTasks);
    } catch (err) {
      notifyError(err);
    }
  }, [fetchHarnesses, notifyError, refreshDefaultRemoteQuota, refreshGitAndSessions]);

  useEffect(() => {
    void loadAll();
  }, [loadAll]);

  // Auto-refresh permissions status on window focus when OnboardingModal or Settings › Permissions is active
  useEffect(() => {
    if (!shouldAutoRefreshPermissionsOnFocus({ onboardingOpen, nav, settingsTab })) {
      return;
    }
    const refreshOnReturn = () => {
      void refreshPermissions();
      void humaApi.getAutostartStatus().then(setAutostart).catch(() => {});
    };
    const onVisibility = () => {
      if (document.visibilityState === "visible") {
        refreshOnReturn();
      }
    };
    window.addEventListener("focus", refreshOnReturn);
    document.addEventListener("visibilitychange", onVisibility);
    return () => {
      window.removeEventListener("focus", refreshOnReturn);
      document.removeEventListener("visibilitychange", onVisibility);
    };
  }, [onboardingOpen, nav, settingsTab, refreshPermissions]);

  // Refresh permissions whenever navigating to Settings › Permissions
  useEffect(() => {
    if (nav === "settings" && settingsTab === "permissions") {
      void refreshPermissions();
    }
  }, [nav, settingsTab, refreshPermissions]);

  // Subscribe to Tauri v2 push events
  useEffect(() => {
    let active = true;
    const unlisteners: Array<() => void> = [];
    let lastPulledRefreshAt = 0;
    let pulledRefreshTimer: ReturnType<typeof setTimeout> | null = null;

    const triggerPulledRefresh = () => {
      if (!active) return;
      lastPulledRefreshAt = Date.now();
      void refreshGitAndSessions({ includeLive: false });
      void humaApi
        .getDaemonStatus()
        .then((dae) => {
          if (active) setDaemon(dae);
        })
        .catch(() => {});
    };

    const schedulePulledRefresh = () => {
      const elapsed = Date.now() - lastPulledRefreshAt;
      if (elapsed >= 1500) {
        if (pulledRefreshTimer) {
          clearTimeout(pulledRefreshTimer);
          pulledRefreshTimer = null;
        }
        triggerPulledRefresh();
      } else if (!pulledRefreshTimer) {
        pulledRefreshTimer = setTimeout(() => {
          pulledRefreshTimer = null;
          triggerPulledRefresh();
        }, 1500 - elapsed);
      }
    };

    const handleNavigateEvent = (payload: NavNavigateEvent) => {
      if (!active || !payload) return;
      const wantsUpdateModal = Boolean(payload.openUpdateModal);
      if (typeof payload.view === "string" && VALID_NAV_VIEWS.has(payload.view as NavView)) {
        setNav(payload.view as NavView);
      } else if (typeof payload.tab === "string" && VALID_NAV_VIEWS.has(payload.tab as NavView)) {
        setNav(payload.tab as NavView);
      } else if (wantsUpdateModal) {
        setNav("settings");
      }
      if (payload.harness) {
        setSelectedAgent(payload.harness);
      }
      if (typeof payload.tab === "string" && VALID_SETTINGS_TABS.has(payload.tab as SettingsTab)) {
        setSettingsTab(payload.tab as SettingsTab);
      } else if (wantsUpdateModal) {
        setSettingsTab("updates");
      }
      if (wantsUpdateModal) {
        setUpdateModalOpen(true);
        const current = updateStateRef.current;
        const needsRefresh =
          !current ||
          current.phase === "idle" ||
          current.phase === "upToDate" ||
          (!current.latestVersion && current.phase !== "checking");
        if (needsRefresh && !inFlightNavUpdateSyncRef.current) {
          inFlightNavUpdateSyncRef.current = true;
          void (async () => {
            try {
              const fresh = await humaApi.updateGetState();
              if (!active) return;
              setUpdateState(fresh);
              const stillEmpty =
                fresh.phase === "idle" ||
                (!fresh.latestVersion && fresh.phase !== "checking" && fresh.phase !== "upToDate");
              if (stillEmpty) {
                const checked = await humaApi.updateCheck(true);
                if (active) setUpdateState(checked);
              }
            } catch {
              // Keep Settings › Updates & About accessible even if offline
            } finally {
              inFlightNavUpdateSyncRef.current = false;
            }
          })();
        }
      }
    };

    const setup = async () => {
      const subs = await Promise.all([
        subscribeEvent("daemon:state-changed", (payload) => {
          if (active) setDaemon(payload);
        }),
        subscribeEvent("update:state-changed", (payload) => {
          if (active) setUpdateState(payload);
        }),
        subscribeEvent("git:operation-status", (payload) => {
          if (!active) return;
          setGitBusyOp(payload.running ? payload.op : null);
          if (payload.op === "sync") setSyncing(payload.running);
          if (payload.op === "pull") setPulling(payload.running);
        }),
        subscribeEvent("nav:navigate", handleNavigateEvent),
        subscribeEvent("huma:navigate", handleNavigateEvent),
        subscribeEvent("harnesses:changed", () => {
          if (!active) return;
          harnessesCacheRef.current = null;
          void fetchHarnesses({ force: true }).catch(() => {});
        }),
        subscribeEvent("auto-mirror:progress", (payload) => {
          if (!active || !payload?.harness) return;
          setMirrorProgressByHarness((prev) => {
            if (!payload.active) {
              if (!(payload.harness in prev)) return prev;
              const next = { ...prev };
              delete next[payload.harness];
              return next;
            }
            return { ...prev, [payload.harness]: payload };
          });
          if (!payload.active) {
            harnessesCacheRef.current = null;
            void fetchHarnesses({ force: true }).catch(() => {});
          }
        }),
        subscribeEvent("auto-mirror:updated", () => {
          if (!active) return;
          harnessesCacheRef.current = null;
          void fetchHarnesses({ force: true }).catch(() => {});
        }),
        subscribeEvent("auto-mirror:reconciled", () => {
          if (!active) return;
          harnessesCacheRef.current = null;
          void fetchHarnesses({ force: true }).catch(() => {});
        }),
        subscribeEvent("sync:pulled", () => {
          if (!active) return;
          schedulePulledRefresh();
        }),
        subscribeEvent("sessions:updated", () => {
          if (!active) return;
          schedulePulledRefresh();
        }),
        subscribeEvent("tailscale:state-changed", (payload) => {
          if (!active) return;
          setTailscaleStatus(payload);
          if (!payload.syncingPeerId) {
            setTailscaleSyncProgress(null);
          }
        }),
        subscribeEvent("tailscale:sync-progress", (payload) => {
          if (!active) return;
          setTailscaleSyncProgress(payload);
        }),
      ]);
      void humaApi
        .tailscaleStatus()
        .then((ts) => {
          if (active) setTailscaleStatus(ts);
        })
        .catch(() => {});
      if (!active) {
        for (const u of subs) u();
      } else {
        unlisteners.push(...subs);
      }
    };

    void setup();
    return () => {
      active = false;
      if (pulledRefreshTimer) {
        clearTimeout(pulledRefreshTimer);
        pulledRefreshTimer = null;
      }
      for (const u of unlisteners) u();
    };
  }, [fetchHarnesses, refreshGitAndSessions]);

  // Derived session counts per agent
  const unifiedSessions = useMemo(
    () =>
      buildUnifiedSessions(
        sessionsData,
        config?.deviceId ?? status?.deviceId ?? null,
        config?.deviceName ?? null,
      ),
    [sessionsData, config?.deviceId, status?.deviceId, config?.deviceName],
  );
  const trackedSessionsCountRef = useRef(0);
  trackedSessionsCountRef.current = sessionsData?.sessions.length ?? 0;
  const sessionCountsByHarness = useMemo(() => {
    const map: Record<string, number> = {};
    for (const s of unifiedSessions) {
      map[s.harness] = (map[s.harness] ?? 0) + 1;
    }
    return map;
  }, [unifiedSessions]);

  const syncedSessionsCount = useMemo(
    () => unifiedSessions.filter((s) => s.state === "synced").length,
    [unifiedSessions],
  );

  const connectedAgentsCount = useMemo(
    () => filterConnectedAgents(harnesses, sessionCountsByHarness).length,
    [harnesses, sessionCountsByHarness],
  );

  const recentSessions = useMemo<SessionSummary[]>(() => {
    const list = sessionsData?.sessions ?? [];
    return [...list]
      .sort((a, b) => {
        const ta = Date.parse(a.lastTurnAt || a.meta.updatedAt || a.meta.createdAt || "") || 0;
        const tb = Date.parse(b.lastTurnAt || b.meta.updatedAt || b.meta.createdAt || "") || 0;
        return tb - ta;
      })
      .slice(0, 6);
  }, [sessionsData]);

  const handleOpenSearch = useCallback(() => {
    setNav("sessions");
    requestAnimationFrame(() => {
      window.dispatchEvent(new CustomEvent("huma:focus-search"));
      requestAnimationFrame(() => {
        window.dispatchEvent(new CustomEvent("huma:focus-search"));
      });
    });
  }, []);

  const handleOpenRecentSession = useCallback((session: SessionSummary | UnifiedSessionRow) => {
    const key =
      "key" in session && typeof session.key === "string" && session.key
        ? session.key
        : (() => {
            const meta = "meta" in session ? session.meta : undefined;
            const sid = session.sessionId ?? meta?.id ?? null;
            if (sid) return `session:${sid}`;
            const slug = meta?.slug ?? ("slug" in session ? session.slug : null);
            return session.projectFingerprint && slug
              ? `${session.projectFingerprint}/${slug}`
              : null;
          })();
    setSelectedAgent("all");
    setSelectedDeviceFilter("all");
    if (key) {
      setSelectedSessionKey(key);
    }
    setNav("sessions");
    requestAnimationFrame(() => {
      window.dispatchEvent(new CustomEvent("huma:open-session", { detail: { session } }));
      requestAnimationFrame(() => {
        window.dispatchEvent(new CustomEvent("huma:open-session", { detail: { session } }));
      });
    });
  }, []);

  // Actions
  const handleCopyText = useCallback(
    (text: string) => {
      if (navigator.clipboard?.writeText) {
        navigator.clipboard.writeText(text).catch(() => {});
      }
      notify(`${tr.toasts.copied}: ${text.slice(0, 44)}`, "info");
    },
    [notify, tr],
  );

  const handleInitHuma = async () => {
    setInitializing(true);
    try {
      await humaApi.initHuma();
      await loadAll();
      notify(tr.toasts.initialized, "success");
    } catch (err) {
      notifyError(err);
    } finally {
      setInitializing(false);
    }
  };

  const handleSyncNow = async (remoteName?: string) => {
    const targetName =
      remoteName ??
      remotes.find((r) => r.isDefault)?.name ??
      config?.defaultRemote ??
      "default";
    const prevDaemon = daemon;
    const prevSessionCount = trackedSessionsCountRef.current;
    setSyncing(true);
    setSyncingRemoteName(targetName);
    setGitBusyOp("sync");
    notify(tr.toasts.syncStarted(targetName), "info");
    try {
      let alreadyInProgress = false;
      let syncRes:
        | Awaited<ReturnType<typeof humaApi.gitSync>>
        | Awaited<ReturnType<typeof humaApi.daemonSyncNow>>
        | null = null;
      if (remoteName) {
        const res = await humaApi.gitSync({ remoteName });
        alreadyInProgress = Boolean(res?.alreadyInProgress);
        syncRes = res;
      } else {
        const res = await humaApi.daemonSyncNow();
        alreadyInProgress = Boolean(res?.alreadyInProgress);
        syncRes = res;
      }
      if (alreadyInProgress) {
        notify(tr.toasts.syncAlreadyInProgress(targetName), "info");
        return;
      }
      await refreshGitAndSessions({ includeLive: false });
      const nextDaemon = await humaApi.getDaemonStatus().catch(() => null);
      if (nextDaemon) setDaemon(nextDaemon);
      const remotesRes = await humaApi.listRemotes();
      setRemotes(remotesRes.remotes);
      const quotaTarget =
        remotesRes.remotes.find((r) => r.name === targetName) ??
        remotesRes.remotes.find((r) => r.isDefault) ??
        null;
      if (quotaTarget && isQuotaSupportedRemote(quotaTarget)) {
        invalidateCachedRemoteQuota(quotaTarget.name);
        void refreshRemoteQuota(quotaTarget.name, { forceRefresh: true });
      }
      refreshLiveOverlayInBackground();
      const outcome = extractSyncOutcomeCounts(
        syncRes && "pulled" in syncRes ? syncRes : undefined,
        prevDaemon,
        nextDaemon ?? (syncRes && "state" in syncRes && syncRes.state ? { ...(prevDaemon ?? { running: true, stalePidCleaned: false, pid: null, logPath: "" }), state: syncRes.state } : null),
        {
          prevSessionCount,
          nextSessionCount: trackedSessionsCountRef.current,
        },
      );
      if (outcome.pulledSessions > 0 || outcome.pushedSessions > 0) {
        notify(
          tr.toasts.syncBidirectionalSummary(outcome.pulledSessions, outcome.pushedSessions),
          "success",
        );
      } else {
        notify(
          remoteName ? tr.toasts.syncRemoteDone(remoteName) : tr.toasts.syncDone,
          "success",
        );
      }
    } catch (err) {
      notifyError(err);
    } finally {
      setSyncing(false);
      setSyncingRemoteName(null);
      setGitBusyOp(null);
      void humaApi.getDaemonStatus().then(setDaemon).catch(() => {});
    }
  };

  const handleSnapshotAll = async () => {
    setSnapshotting(true);
    setGitBusyOp("snapshot");
    try {
      const res = await humaApi.snapshotNow({ all: true });
      await refreshGitAndSessions({ includeLive: false });
      refreshLiveOverlayInBackground();
      if (res.committed && res.shortSha) {
        setSelectedCommitSha(res.sha);
        notify(tr.toasts.snapshotDone(res.shortSha), "success");
      } else {
        notify(res.reason || tr.toasts.snapshotNoChanges, "info");
      }
    } catch (err) {
      notifyError(err);
    } finally {
      setSnapshotting(false);
      setGitBusyOp(null);
    }
  };

  const handleSnapshotSession = async (row: UnifiedSessionRow) => {
    try {
      const res = await humaApi.snapshotNow({
        all: row.isUntrackedLive,
        projectFingerprint: row.projectFingerprint,
        sessionSlug: row.isUntrackedLive ? undefined : row.slug,
        harness: row.harness,
      });
      await refreshGitAndSessions({ includeLive: false });
      refreshLiveOverlayInBackground();
      if (res.committed && res.shortSha) {
        notify(tr.toasts.snapshotDone(res.shortSha), "success");
      } else {
        notify(res.reason || tr.toasts.snapshotNoChanges, "info");
      }
    } catch (err) {
      notifyError(err);
    }
  };

  const handleTogglePauseDaemon = async () => {
    setDaemonOp(true);
    try {
      const paused = Boolean(daemon?.state?.paused || daemon?.state?.phase === "paused");
      if (paused) {
        await humaApi.daemonResume();
      } else {
        await humaApi.daemonPause();
      }
      const next = await humaApi.getDaemonStatus();
      setDaemon(next);
    } catch (err) {
      notify(formatIpcError(err), "error");
    } finally {
      setDaemonOp(false);
    }
  };

  const handleToggleRunDaemon = async () => {
    setDaemonOp(true);
    try {
      if (daemon?.running) {
        await humaApi.daemonStop();
      } else {
        await humaApi.daemonStart({
          idleSeconds: config?.idleSeconds,
          intervalSeconds: config?.intervalSeconds,
        });
      }
      const next = await humaApi.getDaemonStatus();
      setDaemon(next);
    } catch (err) {
      notify(formatIpcError(err), "error");
    } finally {
      setDaemonOp(false);
    }
  };

  const handlePull = async (remoteName?: string) => {
    const targetName =
      remoteName ??
      remotes.find((r) => r.isDefault)?.name ??
      config?.defaultRemote ??
      remotes[0]?.name ??
      "origin";
    const prevDaemon = daemon;
    const prevSessionCount = trackedSessionsCountRef.current;
    setPulling(true);
    setPullingRemoteName(targetName);
    setGitBusyOp("pull");
    notify(tr.toasts.pullStarted(targetName), "info");
    try {
      const res = await humaApi.gitPull({ remoteName: targetName, autoMerge: true });
      await refreshGitAndSessions({ includeLive: false });
      const nextDaemon = await humaApi.getDaemonStatus().catch(() => null);
      if (nextDaemon) setDaemon(nextDaemon);
      refreshLiveOverlayInBackground();
      const outcome = extractSyncOutcomeCounts(res, prevDaemon, nextDaemon, {
        prevSessionCount,
        nextSessionCount: trackedSessionsCountRef.current,
      });
      if (outcome.pulledSessions > 0 || outcome.pulledTurns > 0) {
        notify(
          tr.toasts.pullRemoteDone(targetName, outcome.pulledSessions, outcome.pulledTurns),
          "success",
        );
      } else if (outcome.anyPulled) {
        notify(tr.toasts.pulled, "success");
      } else {
        notify(tr.toasts.pullRemoteUpToDate(targetName), "info");
      }
    } catch (err) {
      notifyError(err);
    } finally {
      setPulling(false);
      setPullingRemoteName(null);
      setGitBusyOp(null);
      void humaApi.getDaemonStatus().then(setDaemon).catch(() => {});
    }
  };

  const handlePush = async () => {
    setGitBusyOp("push");
    try {
      await humaApi.gitPush({ autoForkOnDiverge: true });
      await refreshGitAndSessions();
      notify(tr.toasts.pushed, "success");
    } catch (err) {
      notify(formatIpcError(err), "error");
    } finally {
      setGitBusyOp(null);
    }
  };

  const handleCreateCheckpoint = async (name?: string, message?: string) => {
    setGitBusyOp("checkpoint");
    try {
      const res = await humaApi.gitCreateCheckpoint({ name, message });
      await refreshGitAndSessions();
      notify(tr.toasts.checkpointCreated(res.tagName || res.name || "HEAD"), "success");
    } catch (err) {
      notify(formatIpcError(err), "error");
    } finally {
      setGitBusyOp(null);
    }
  };

  const handleSwitchBranch = async (name: string) => {
    setGitBusyOp("checkout");
    try {
      await humaApi.gitSwitchBranch(name);
      await refreshGitAndSessions();
      notify(tr.toasts.switchedBranch(name), "success");
    } catch (err) {
      notify(formatIpcError(err), "error");
    } finally {
      setGitBusyOp(null);
    }
  };

  const handleMergeRef = async (refName: string) => {
    setGitBusyOp("merge");
    try {
      const res = await humaApi.gitMerge({ refName });
      await refreshGitAndSessions();
      if (res.mergeCommit) setSelectedCommitSha(res.mergeCommit);
      notify(tr.toasts.merged(refName), "success");
    } catch (err) {
      notify(formatIpcError(err), "error");
    } finally {
      setGitBusyOp(null);
    }
  };

  const handleLoadMoreCommits = async () => {
    try {
      const res = await humaApi.gitLog({ limit: 60, skip: commits.length, all: true });
      setCommits((prev) => [...prev, ...res.entries]);
      setHasMoreCommits(res.hasMore);
    } catch (err) {
      notify(formatIpcError(err), "error");
    }
  };

  const handleChangeLanguage = async (pref: LanguagePreference) => {
    try {
      const res = await humaApi.setLanguage(pref);
      setLocale(res.locale);
      setLanguagePref(res.savedLanguage ?? "auto");
      setBootstrap((prev) =>
        prev ? { ...prev, locale: res.locale, savedLanguage: res.savedLanguage } : prev,
      );
      notify(getTranslations(res.locale).toasts.configSaved, "success");
    } catch (err) {
      notify(formatIpcError(err), "error");
    }
  };

  const handleUpdateConfig = async (patch: ConfigPatch) => {
    try {
      const next = await humaApi.updateConfig(patch);
      setConfig((prev) => (prev ? { ...prev, ...next } : next));
      if (patch.closeToTray !== undefined) {
        setBootstrap((prev) =>
          prev ? { ...prev, closeToTray: patch.closeToTray } : prev,
        );
      }
      notify(tr.toasts.configSaved, "success");
    } catch (err) {
      notifyError(err);
    }
  };

  const handleToggleAutostart = async (enabled: boolean) => {
    try {
      const res = await humaApi.setAppAutostart(enabled);
      setAutostart((prev) =>
        prev
          ? { ...prev, appAutostartEnabled: res.enabled }
          : {
              appAutostartEnabled: res.enabled,
              daemonLaunchAgentSupported: false,
              daemonLaunchAgentInstalled: false,
              daemonLaunchAgentLoaded: null,
            },
      );
      setPermissions((prev) => (prev ? { ...prev, loginItemEnabled: res.enabled } : prev));
      notify(tr.toasts.configSaved, "success");
    } catch (err) {
      notifyError(err);
    }
  };

  const handleMigrationCompleted = useCallback(
    (report: V1MigrationReport) => {
      setMigrationStatus((prev) => ({
        v1RepoExists: prev?.v1RepoExists ?? true,
        v1HomePath: prev?.v1HomePath ?? "~/.huma/repo",
        v2HomePath: prev?.v2HomePath ?? "~/.huma/v2",
        migrated: true,
        report,
      }));
      setBootstrap((prev) =>
        prev
          ? {
              ...prev,
              initialized: true,
              v2Migrated: true,
              migrationPromptNeeded: false,
            }
          : prev,
      );
      void refreshGitAndSessions({ includeLive: false });
    },
    [refreshGitAndSessions],
  );

  const handleToggleHarness = async (harness: HarnessType, enabled: boolean) => {
    try {
      const next = await humaApi.setHarnessEnabled(harness, enabled);
      harnessesCacheRef.current = null;
      setConfig(next);
      setHarnesses((prev) =>
        prev.map((h) => (h.harness === harness ? { ...h, enabled } : h)),
      );
    } catch (err) {
      notifyError(err);
    }
  };

  const handleSetAutoMirrorMode = async (harness: HarnessType, mode: AutoMirrorMode) => {
    const target = harnesses.find((h) => h.harness === harness);
    const prevMode = target ? resolveAutoMirrorMode(target) : "off";
    try {
      const next = await humaApi.setHarnessAutoMirrorMode(harness, mode);
      harnessesCacheRef.current = null;
      setConfig(next);
      setHarnesses((prev) =>
        prev.map((h) =>
          h.harness === harness
            ? { ...h, autoMirrorMode: mode, autoMirror: mode !== "off" }
            : h,
        ),
      );
      void fetchHarnesses({ force: true }).catch(() => {});
      const displayName = target?.displayName || getHarnessMeta(harness).displayName;
      if (mode === "cross-agent") {
        notify(tr.toasts.autoMirrorEnabled(displayName), "success");
      } else if (mode === "same-harness") {
        if (prevMode === "cross-agent") {
          notify(tr.toasts.autoMirrorCrossAgentDisabled(displayName), "info");
        } else {
          notify(
            harness === "antigravity"
              ? tr.toasts.autoMirrorEnabledRestartHint(displayName)
              : tr.toasts.autoMirrorSameHarnessEnabled(displayName),
            "success",
          );
        }
      } else {
        notify(tr.toasts.autoMirrorDisabled(displayName), "info");
      }
    } catch (err) {
      notifyError(err);
    }
  };

  const handleRunAutoMirrorNow = async (
    harness?: HarnessType,
  ): Promise<AutoMirrorRunReport | null> => {
    try {
      const report = await humaApi.runAutoMirrorNow(harness);
      harnessesCacheRef.current = null;
      await fetchHarnesses({ force: true }).catch(() => {});
      if (report.mirroredCount > 0) {
        void refreshGitAndSessions({ includeLive: false });
      }
      const target = harness ? harnesses.find((h) => h.harness === harness) : undefined;
      const displayName = harness
        ? target?.displayName || getHarnessMeta(harness).displayName
        : undefined;
      const isCrossAgent = target ? resolveAutoMirrorMode(target) === "cross-agent" : false;
      if (report.mirroredCount > 0) {
        if (report.failedCount > 0 && displayName) {
          notify(
            tr.toasts.autoMirrorRunPartialFail(
              report.mirroredCount,
              report.failedCount,
              displayName,
            ),
            "info",
          );
        } else if (displayName) {
          if (isCrossAgent) {
            notify(tr.toasts.autoMirrorRunMirrored(report.mirroredCount, displayName), "success");
          } else if (harness === "antigravity" && report.pendingAntigravityRestart) {
            notify(
              tr.toasts.autoMirrorRunSyncedRestartHint(report.mirroredCount, displayName),
              "success",
            );
          } else {
            notify(tr.toasts.autoMirrorRunSynced(report.mirroredCount, displayName), "success");
          }
        } else {
          notify(tr.toasts.autoMirrorRunMirroredAll(report.mirroredCount), "success");
        }
      } else if (report.failedCount > 0 && displayName) {
        notify(tr.toasts.autoMirrorRunFailed(report.failedCount, displayName), "error");
      } else {
        notify(tr.toasts.autoMirrorRunUpToDate(displayName), "info");
      }
      return report;
    } catch (err) {
      notifyError(err);
      return null;
    }
  };

  const handleClearAutoMirrors = async (
    harness: HarnessType,
  ): Promise<ClearAutoMirrorReport | null> => {
    try {
      const report = await humaApi.clearHarnessAutoMirrors(harness);
      harnessesCacheRef.current = null;
      await fetchHarnesses({ force: true }).catch(() => {});
      if (report.removedCount > 0) {
        void refreshGitAndSessions({ includeLive: false });
      }
      const target = harnesses.find((h) => h.harness === harness);
      const displayName = target?.displayName || getHarnessMeta(harness).displayName;
      const feedback = formatClearAutoMirrorToast(report, displayName, tr);
      notify(feedback.text, feedback.tone);
      return report;
    } catch (err) {
      notifyError(err);
      return null;
    }
  };

  const handleRescanHarnesses = async () => {
    try {
      await fetchHarnesses({ force: true });
      notify(tr.toasts.configSaved, "info");
    } catch (err) {
      notifyError(err);
    }
  };

  const handleScanHarnessesForOnboarding = useCallback(async (): Promise<DetectedHarnessInfo[]> => {
    try {
      return await fetchHarnesses({ force: true });
    } catch (err) {
      notifyError(err);
      return [];
    }
  }, [fetchHarnesses, notifyError]);

  const handleOpenPermissionSettings = useCallback(
    async (pane: PermissionPane) => {
      try {
        const res = await humaApi.openSystemPermissionSettings(pane);
        if (res.opened) {
          notify(trRef.current.permissions.openedSettingsToast, "info");
        } else {
          notify(res.message || trRef.current.permissions.nonMacSettingsToast, "info");
        }
      } catch (err) {
        notifyError(err);
      }
    },
    [notify, notifyError],
  );

  const handleCompleteOnboarding = async (options: OnboardingFinishOptions) => {
    try {
      const harnessOverrides: Partial<Record<HarnessType, boolean>> = {};
      for (const [harness, enabled] of Object.entries(options.pendingHarnessOverrides) as Array<
        [HarnessType, boolean | undefined]
      >) {
        if (typeof enabled === "boolean") {
          harnessOverrides[harness] = enabled;
        }
      }

      await humaApi.completeOnboarding({
        startDaemon: options.startDaemon,
        enableAutostart: options.enableAutostart,
        initIfNeeded: !bootstrap?.initialized,
        ...(Object.keys(harnessOverrides).length > 0 ? { harnessOverrides } : {}),
      });

      if (Object.keys(harnessOverrides).length > 0) {
        harnessesCacheRef.current = null;
      }

      setOnboardingOpen(false);
      setNav(options.destination);
      await loadAll();
    } catch (err) {
      notifyError(err);
    }
  };

  const handleSkipOnboarding = async () => {
    try {
      await humaApi.completeOnboarding({
        startDaemon: false,
        enableAutostart: false,
        initIfNeeded: !bootstrap?.initialized,
      });
      setOnboardingOpen(false);
      setNav("overview");
      await loadAll();
    } catch {
      setOnboardingOpen(false);
    }
  };

  const handleReopenOnboarding = async () => {
    try {
      await humaApi.resetOnboarding();
      setBootstrap((prev) => (prev ? { ...prev, onboardingCompleted: false } : prev));
      setPermissions((prev) => (prev ? { ...prev, onboardingCompleted: false } : prev));
      setOnboardingOpen(true);
      void refreshPermissions();
    } catch (err) {
      notifyError(err);
    }
  };

  const handleSetupAntigravitySkill = async (uninstall: boolean) => {
    try {
      const res = await humaApi.setupAntigravitySkill(uninstall);
      notify(`${res.action}: ${res.skillPath}`, "success");
    } catch (err) {
      notifyError(err);
    }
  };

  // Updater actions
  const handleCheckUpdates = async () => {
    try {
      const st = await humaApi.updateCheck(true);
      setUpdateState(st);
      if (st.phase === "available" || st.phase === "readyToRestart") {
        setUpdateModalOpen(true);
      } else if (st.phase === "upToDate") {
        notify(tr.settings.upToDate, "info");
      }
    } catch (err) {
      notify(formatIpcError(err), "error");
    }
  };

  const handleSnoozeUpdate = async () => {
    try {
      const st = await humaApi.updateSnooze(3);
      setUpdateState(st);
      setUpdateModalOpen(false);
      notify(tr.toasts.snoozed, "info");
    } catch (err) {
      notify(formatIpcError(err), "error");
    }
  };

  const handleSkipVersion = async (version: string) => {
    try {
      const st = await humaApi.updateSkipVersion(version);
      setUpdateState(st);
      setUpdateModalOpen(false);
      notify(tr.toasts.skipped(version), "info");
    } catch (err) {
      notify(formatIpcError(err), "error");
    }
  };

  const handleStartDownload = async () => {
    try {
      const st = await humaApi.updateDownload();
      setUpdateState(st);
    } catch (err) {
      notify(formatIpcError(err), "error");
    }
  };

  const handleCancelDownload = async () => {
    try {
      const st = await humaApi.updateCancel();
      setUpdateState(st);
    } catch (err) {
      notify(formatIpcError(err), "error");
    }
  };

  const handleRestartAndInstall = async () => {
    try {
      await humaApi.updateInstallAndRestart();
      setUpdateModalOpen(false);
    } catch (err) {
      notify(formatIpcError(err), "error");
    }
  };

  const handleOpenExternalUrl = (url: string) => {
    void humaApi.openExternalUrl(url).catch((err) => notify(formatIpcError(err), "error"));
  };

  const activeRemote = useMemo(
    () =>
      remotes.find((r) => r.isDefault) ??
      (config?.defaultRemote
        ? remotes.find((r) => r.name === config.defaultRemote)
        : undefined) ??
      remotes[0] ??
      null,
    [remotes, config?.defaultRemote],
  );

  const defaultRemoteName =
    activeRemote?.name ?? config?.defaultRemote ?? null;

  const defaultRemoteQuota = useMemo(() => {
    if (!activeRemote) return null;
    const report = remoteQuotas[activeRemote.name];
    return report && report.supported ? report : null;
  }, [activeRemote, remoteQuotas]);

  // Global keyboard shortcuts: ⌘K / ⌘F search, ⌘1..⌘5 nav views, ⌘R sync, ⌘\ sidebar
  const syncNowActionRef = useRef<() => void>(() => {});
  syncNowActionRef.current = () => {
    if (!syncing && !pulling) {
      void handleSyncNow();
    }
  };

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (!(e.metaKey || e.ctrlKey) || e.altKey) return;
      if (onboardingOpen || updateModalOpen || migrationModalOpen) return;

      const key = e.key.toLowerCase();
      const inEditable = isEditableEventTarget(e.target);

      if (key === "k" || (key === "f" && !inEditable)) {
        e.preventDefault();
        handleOpenSearch();
        return;
      }

      if (inEditable) return;

      if (key === "\\") {
        e.preventDefault();
        setSidebarCollapsed((c) => !c);
        return;
      }

      if (key === "r" && !e.shiftKey) {
        e.preventDefault();
        syncNowActionRef.current();
        return;
      }

      if (key >= "1" && key <= "5" && !e.shiftKey) {
        const idx = Number(key) - 1;
        const targetNav = NAV_SHORTCUT_ORDER[idx];
        if (targetNav) {
          e.preventDefault();
          setNav(targetNav);
        }
      }
    };

    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [onboardingOpen, updateModalOpen, migrationModalOpen, handleOpenSearch]);

  const handleStorageTabKeyDown = useCallback(
    (e: ReactKeyboardEvent<HTMLDivElement>) => {
      if (e.key !== "ArrowLeft" && e.key !== "ArrowRight" && e.key !== "Home" && e.key !== "End") {
        return;
      }
      e.preventDefault();
      const order: readonly NavView[] = ["remotes", "tailscale", "history"];
      const currentIdx = Math.max(0, order.indexOf(nav));
      const nextNav: NavView =
        e.key === "Home"
          ? "remotes"
          : e.key === "End"
            ? "history"
            : e.key === "ArrowRight"
              ? order[(currentIdx + 1) % order.length]!
              : order[(currentIdx + order.length - 1) % order.length]!;
      setNav(nextNav);
      const nextId =
        nextNav === "remotes"
          ? "storage-tab-remotes"
          : nextNav === "tailscale"
            ? "storage-tab-tailscale"
            : "storage-tab-history";
      requestAnimationFrame(() => {
        document.getElementById(nextId)?.focus();
      });
    },
    [nav],
  );

  const showPermissionBanner = shouldShowPermissionBanner({
    onboardingOpen,
    dismissed: permissionBannerDismissed,
    permissions,
    runtimePermissionDenied,
    onPermissionsPage: nav === "settings" && settingsTab === "permissions",
  });
  const deniedDirsCount = summarizeDirectoryAudit(permissions?.directories ?? []).denied;

  const platform = bootstrap?.platform ?? "macos";

  return (
    <div className="app-shell">
      <Sidebar
        platform={platform}
        nav={nav}
        collapsed={sidebarCollapsed}
        connectedAgentsCount={connectedAgentsCount}
        sessionsCount={unifiedSessions.length}
        remotesCount={remotes.length}
        daemon={daemon}
        activeRemote={activeRemote}
        defaultRemote={defaultRemoteName}
        defaultRemoteQuota={defaultRemoteQuota}
        syncing={syncing}
        pulling={pulling}
        tr={tr}
        onSelectNav={setNav}
        onToggleSidebar={() => setSidebarCollapsed((c) => !c)}
        onOpenSearch={handleOpenSearch}
        onSyncNow={() => void handleSyncNow()}
      />

      <div className="main-column">
        <TitleBar
          platform={platform}
          sidebarCollapsed={sidebarCollapsed}
          updateState={updateState}
          tr={tr}
          onToggleSidebar={() => setSidebarCollapsed((c) => !c)}
          onOpenUpdateModal={() => setUpdateModalOpen(true)}
          onSnoozeUpdate={() => void handleSnoozeUpdate()}
        />

        <main className="workspace">
          {showPermissionBanner && (
            <div className="permission-banner-wrap">
              <div className="permission-banner" role="status">
                <div className="permission-banner-copy">
                  <span className="permission-banner-icon" aria-hidden="true">
                    <IconAlert size={14} />
                  </span>
                  <div style={{ minWidth: 0 }}>
                    <span className="permission-banner-title">{tr.permissions.bannerTitle}</span>
                    <span className="permission-banner-desc">
                      {deniedDirsCount > 0
                        ? tr.permissions.bannerCountDesc(deniedDirsCount)
                        : tr.permissions.bannerDesc}
                    </span>
                  </div>
                </div>
                <div className="permission-banner-actions">
                  <button
                    type="button"
                    className="btn btn-sm btn-primary chrome"
                    onClick={() => {
                      setNav("settings");
                      setSettingsTab("permissions");
                    }}
                  >
                    {tr.permissions.bannerAction}
                  </button>
                  <button
                    type="button"
                    className="icon-btn plain chrome"
                    data-kubai-trigger
                    aria-label={tr.permissions.bannerDismiss}
                    onClick={() => setPermissionBannerDismissed(true)}
                  >
                    <IconX size={11} />
                  </button>
                </div>
              </div>
            </div>
          )}

          {nav === "overview" && (
            <OverviewView
              bootstrap={bootstrap}
              status={status}
              config={config}
              daemon={daemon}
              harnesses={harnesses}
              remotes={remotes}
              defaultRemoteQuota={defaultRemoteQuota}
              commits={commits}
              sessions={unifiedSessions}
              recentSessions={recentSessions}
              sessionCountsByHarness={sessionCountsByHarness}
              totalSessionsCount={unifiedSessions.length}
              syncedSessionsCount={syncedSessionsCount}
              refreshToken={refreshToken}
              locale={locale}
              tr={tr}
              busy={{ initializing, syncing, pulling, snapshotting, daemonOp }}
              onInitHuma={() => void handleInitHuma()}
              onSnapshotNow={() => void handleSnapshotAll()}
              onSyncNow={() => void handleSyncNow()}
              onQuickSync={() => void handleSyncNow()}
              onPullNow={() => void handlePull()}
              onQuickPull={() => void handlePull()}
              onTogglePauseDaemon={() => void handleTogglePauseDaemon()}
              onToggleRunDaemon={() => void handleToggleRunDaemon()}
              onSelectNav={setNav}
              onNavigateRemotes={() => setNav("remotes")}
              onNavigateHistory={() => setNav("history")}
              onNavigateAgents={() => setNav("agents")}
              onOpenSession={handleOpenRecentSession}
              onOpenAgentSessions={(harness) => {
                setSelectedAgent(harness);
                setSelectedDeviceFilter("all");
                setNav("sessions");
              }}
              onOpenRemoteSessions={(harness) => {
                setSelectedAgent(harness ?? "all");
                setSelectedDeviceFilter("remote");
                setNav("sessions");
              }}
              onJumpToCommit={(sha) => {
                setSelectedCommitSha(sha);
                setNav("history");
              }}
            />
          )}

          {nav === "agents" && (
            <AgentsView
              bootstrap={bootstrap}
              harnesses={harnesses}
              sessionCountsByHarness={sessionCountsByHarness}
              mirrorProgressByHarness={mirrorProgressByHarness}
              tr={tr}
              onToggleHarness={handleToggleHarness}
              onSetAutoMirrorMode={handleSetAutoMirrorMode}
              onRunAutoMirrorNow={handleRunAutoMirrorNow}
              onClearAutoMirrors={handleClearAutoMirrors}
              onRescanHarnesses={handleRescanHarnesses}
              onOpenAgentSessions={(harness) => {
                setSelectedAgent(harness);
                setSelectedDeviceFilter("all");
                setNav("sessions");
              }}
            />
          )}

          {nav === "sessions" && (
            <SessionsView
              sessionsData={sessionsData}
              harnesses={harnesses}
              selectedAgent={selectedAgent}
              selectedSessionKey={selectedSessionKey}
              localDeviceId={config?.deviceId ?? status?.deviceId ?? null}
              localDeviceName={config?.deviceName ?? null}
              deviceFilter={selectedDeviceFilter}
              locale={locale}
              tr={tr}
              onSelectAgent={setSelectedAgent}
              onSelectDeviceFilter={setSelectedDeviceFilter}
              onSelectSessionKey={setSelectedSessionKey}
              onJumpToCommit={(shaOrShort) => {
                const match = commits.find(
                  (c) => c.sha === shaOrShort || c.shortSha === shaOrShort,
                );
                setSelectedCommitSha(match?.sha ?? shaOrShort);
                setNav("history");
              }}
              onSnapshotSession={handleSnapshotSession}
              onCopyText={handleCopyText}
              onNotify={notify}
              refreshToken={refreshToken}
            />
          )}

          {(nav === "remotes" || nav === "tailscale" || nav === "history") && (
            <div className={`storage-shell${nav === "history" ? " is-history" : ""}`}>
              <div className="storage-shell-head">
                <div className="storage-shell-top">
                  <div className="storage-shell-title-block">
                    <h1 className="page-title">{tr.nav.storageAndHistory}</h1>
                    <p className="page-subtitle">{tr.top.storageSubtitle}</p>
                  </div>
                  {nav === "remotes" && (
                    <button
                      type="button"
                      className="btn btn-primary chrome"
                      data-kubai-trigger=""
                      onClick={() => window.dispatchEvent(new CustomEvent("huma:open-add-remote"))}
                    >
                      <IconPlus size={13} />
                      <span>{tr.remotes.addBtn}</span>
                    </button>
                  )}
                </div>

                <div
                  className="storage-subtabs chrome"
                  role="tablist"
                  aria-label={tr.top.storageTabsAria}
                  onKeyDown={handleStorageTabKeyDown}
                >
                  <button
                    id="storage-tab-remotes"
                    type="button"
                    role="tab"
                    aria-selected={nav === "remotes"}
                    aria-controls="storage-panel-remotes"
                    tabIndex={nav === "remotes" ? 0 : -1}
                    className={`storage-subtab tabular ${nav === "remotes" ? "active" : ""}`}
                    onClick={() => setNav("remotes")}
                  >
                    {tr.top.storageTabRemotes} ({remotes.length})
                  </button>
                  <button
                    id="storage-tab-tailscale"
                    type="button"
                    role="tab"
                    aria-selected={nav === "tailscale"}
                    aria-controls="storage-panel-tailscale"
                    tabIndex={nav === "tailscale" ? 0 : -1}
                    className={`storage-subtab tabular ${nav === "tailscale" ? "active" : ""}`}
                    onClick={() => setNav("tailscale")}
                  >
                    {tailscaleStatus?.backendState === "Running" && (
                      <span
                        className="ts-live-dot"
                        style={{ display: "inline-block", marginRight: 6 }}
                        aria-hidden="true"
                      />
                    )}
                    {tr.top.storageTabTailscale}
                  </button>
                  <button
                    id="storage-tab-history"
                    type="button"
                    role="tab"
                    aria-selected={nav === "history"}
                    aria-controls="storage-panel-history"
                    tabIndex={nav === "history" ? 0 : -1}
                    className={`storage-subtab tabular ${nav === "history" ? "active" : ""}`}
                    onClick={() => setNav("history")}
                  >
                    {tr.top.storageTabHistory} ({commits.length})
                  </button>
                </div>
              </div>

              <div
                className="storage-shell-body"
                role="tabpanel"
                id={
                  nav === "remotes"
                    ? "storage-panel-remotes"
                    : nav === "tailscale"
                      ? "storage-panel-tailscale"
                      : "storage-panel-history"
                }
                aria-labelledby={
                  nav === "remotes"
                    ? "storage-tab-remotes"
                    : nav === "tailscale"
                      ? "storage-tab-tailscale"
                      : "storage-tab-history"
                }
              >
                {nav === "remotes" ? (
                  <RemotesView
                    embedded
                    remotes={remotes}
                    tools={tools}
                    daemon={daemon}
                    syncingRemoteName={syncingRemoteName}
                    pullingRemoteName={pullingRemoteName}
                    cachedQuotas={remoteQuotas}
                    locale={locale}
                    tr={tr}
                    onRefreshRemotes={refreshRemotes}
                    onSyncRemote={(remoteName) => handleSyncNow(remoteName)}
                    onPullRemote={(remoteName) => handlePull(remoteName)}
                    onQuotaUpdated={(remoteName, report) => {
                      setCachedRemoteQuota(remoteName, report);
                      setRemoteQuotas((prev) => ({ ...prev, [remoteName]: report }));
                    }}
                    onNotify={notify}
                  />
                ) : nav === "tailscale" ? (
                  <TailscaleView
                    status={tailscaleStatus}
                    syncProgress={tailscaleSyncProgress}
                    locale={locale}
                    tr={tr}
                    onStatusUpdated={setTailscaleStatus}
                    onSessionsSynced={async () => {
                      setRefreshToken((n) => n + 1);
                      await loadAll();
                    }}
                    onNotify={notify}
                  />
                ) : (
                  <HistoryView
                    embedded
                    refs={gitRefs}
                    commits={commits}
                    hasMore={hasMoreCommits}
                    selectedCommitSha={selectedCommitSha}
                    locale={locale}
                    tr={tr}
                    busyOp={gitBusyOp}
                    onSelectCommitSha={setSelectedCommitSha}
                    onSnapshot={handleSnapshotAll}
                    onPull={handlePull}
                    onPush={handlePush}
                    onSync={() => handleSyncNow()}
                    onCreateCheckpoint={handleCreateCheckpoint}
                    onSwitchBranch={handleSwitchBranch}
                    onMergeRef={handleMergeRef}
                    onLoadMore={handleLoadMoreCommits}
                    onOpenSession={(projectFingerprint, sessionSlug) => {
                      setSelectedAgent("all");
                      setSelectedDeviceFilter("all");
                      setSelectedSessionKey(
                        projectFingerprint ? `${projectFingerprint}/${sessionSlug}` : sessionSlug,
                      );
                      setNav("sessions");
                    }}
                    onCopyText={handleCopyText}
                    onNotify={notify}
                    refreshToken={refreshToken}
                  />
                )}
              </div>
            </div>
          )}

          {nav === "settings" && (
            <SettingsView
              tab={settingsTab}
              bootstrap={bootstrap}
              config={config}
              autostart={autostart}
              harnesses={harnesses}
              sessionCountsByHarness={sessionCountsByHarness}
              permissions={permissions}
              checkingPermissions={checkingPermissions}
              updateState={updateState}
              migrationStatus={migrationStatus}
              languagePref={languagePref}
              theme={theme}
              tr={tr}
              onSelectTab={setSettingsTab}
              onUpdateConfig={handleUpdateConfig}
              onChangeLanguage={handleChangeLanguage}
              onChangeTheme={setTheme}
              onToggleAutostart={handleToggleAutostart}
              onOpenMigrationWizard={() => setMigrationModalOpen(true)}
              onToggleHarness={handleToggleHarness}
              onRescanHarnesses={handleRescanHarnesses}
              onSetupAntigravitySkill={handleSetupAntigravitySkill}
              onRefreshPermissions={async () => {
                await refreshPermissions();
              }}
              onOpenPermissionSettings={handleOpenPermissionSettings}
              onReopenOnboarding={handleReopenOnboarding}
              onCheckUpdates={handleCheckUpdates}
              onOpenUpdateModal={() => setUpdateModalOpen(true)}
              onCopyText={handleCopyText}
              onNotify={notify}
            />
          )}
        </main>
      </div>

      <OnboardingModal
        open={onboardingOpen}
        bootstrap={bootstrap}
        permissions={permissions}
        harnesses={harnesses}
        locale={locale}
        tr={tr}
        onChangeLanguage={(loc) => handleChangeLanguage(loc)}
        onRefreshPermissions={refreshPermissions}
        onOpenPermissionSettings={handleOpenPermissionSettings}
        onScanHarnesses={handleScanHarnessesForOnboarding}
        onToggleHarness={handleToggleHarness}
        onFinish={handleCompleteOnboarding}
        onSkip={handleSkipOnboarding}
      />

      <UpdateModal
        open={updateModalOpen}
        updateState={updateState}
        daemonUploading={
          isDaemonPulling(daemon?.state) || daemon?.state?.phase === "uploading"
        }
        locale={locale}
        tr={tr}
        onClose={() => setUpdateModalOpen(false)}
        onSnooze3Days={() => void handleSnoozeUpdate()}
        onSkipVersion={(ver) => void handleSkipVersion(ver)}
        onStartDownload={() => void handleStartDownload()}
        onCancelDownload={() => void handleCancelDownload()}
        onRestartAndInstall={() => void handleRestartAndInstall()}
        onLaterOnQuit={() => {
          setUpdateModalOpen(false);
          notify(tr.toasts.stagedOnQuit, "info");
        }}
        onOpenReleasePage={handleOpenExternalUrl}
      />

      <V1MigrationModal
        open={migrationModalOpen}
        status={migrationStatus}
        tr={tr}
        onClose={() => setMigrationModalOpen(false)}
        onMigrated={handleMigrationCompleted}
        onNotify={notify}
      />

      <Toast
        toast={toast}
        dismissLabel={tr.common.dismissToast}
        onDismiss={dismissToast}
      />
    </div>
  );
}
