import { useEffect, useRef, useState, type KeyboardEvent as ReactKeyboardEvent } from "react";
import { AgentIcon } from "../components/AgentIcon.tsx";
import {
  IconCheck,
  IconChevronDown,
  IconChevronRight,
  IconChevronUp,
  IconLayers,
  IconMoreHorizontal,
  IconPause,
  IconPlay,
  IconSync,
  IconX,
} from "../components/Icons.tsx";
import "../styles/manage-spotify.css";
import {
  shortenHomePath,
  splitCatalogAgents,
  splitDetectedByConnection,
} from "../lib/agent-icons-data.ts";
import { formatBytes, getHarnessMeta, type TranslationBundle } from "../lib/i18n.ts";
import type {
  AppBootstrap,
  AutoMirrorMode,
  AutoMirrorProgressEvent,
  AutoMirrorRunReport,
  ClearAutoMirrorReport,
  DetectedHarnessInfo,
  HarnessType,
} from "../lib/types.ts";

function IconTrashMini() {
  return (
    <svg
      width={11}
      height={11}
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      strokeWidth={1.6}
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden="true"
    >
      <path d="M3 6h18" />
      <path d="M8 6V4a1 1 0 0 1 1-1h6a1 1 0 0 1 1 1v2" />
      <path d="M19 6l-1 14a2 2 0 0 1-2 2H8a2 2 0 0 1-2-2L5 6" />
    </svg>
  );
}

const TEXT_NATIVE_CROSS_AGENT_HARNESSES: ReadonlySet<HarnessType> = new Set([
  "claude-code",
  "codex",
  "gemini-cli",
  "kimi",
  "opencode",
  "pi",
  "pi-desktop",
  "cursor",
  "qoder",
  "qoder-cn",
  "omp",
  "stepcode",
  "workbuddy",
  "workbuddy-ai",
  "codebuddy",
  "zcode",
]);

const NATIVE_BINARY_MIRROR_HARNESSES: ReadonlySet<HarnessType> = new Set([
  "antigravity",
  "agy-cli",
]);

export function resolveAutoMirrorSupportsCrossAgent(
  agent: Pick<DetectedHarnessInfo, "harness" | "supportsCrossAgentMirror">,
): boolean {
  if (typeof agent.supportsCrossAgentMirror === "boolean") {
    return agent.supportsCrossAgentMirror;
  }
  return TEXT_NATIVE_CROSS_AGENT_HARNESSES.has(agent.harness);
}

export function resolveAutoMirrorSupportsNative(
  agent: Pick<
    DetectedHarnessInfo,
    "harness" | "supportsNativeAutoMirror" | "supportsCrossAgentMirror"
  >,
): boolean {
  if (typeof agent.supportsNativeAutoMirror === "boolean") {
    return agent.supportsNativeAutoMirror;
  }
  if (resolveAutoMirrorSupportsCrossAgent(agent)) {
    return true;
  }
  return NATIVE_BINARY_MIRROR_HARNESSES.has(agent.harness);
}

export function resolveAutoMirrorMode(
  agent: Pick<
    DetectedHarnessInfo,
    | "harness"
    | "autoMirrorMode"
    | "autoMirror"
    | "supportsNativeAutoMirror"
    | "supportsCrossAgentMirror"
  >,
): AutoMirrorMode {
  if (!resolveAutoMirrorSupportsNative(agent)) {
    return "off";
  }
  const supportsCross = resolveAutoMirrorSupportsCrossAgent(agent);
  if (
    agent.autoMirrorMode === "off" ||
    agent.autoMirrorMode === "same-harness" ||
    agent.autoMirrorMode === "cross-agent"
  ) {
    if (agent.autoMirrorMode === "cross-agent" && !supportsCross) {
      return "same-harness";
    }
    return agent.autoMirrorMode;
  }
  if (typeof agent.autoMirror === "boolean") {
    if (!agent.autoMirror) return "off";
    return supportsCross ? "cross-agent" : "same-harness";
  }
  return "off";
}

export function getAutoMirrorScopeCopy(
  agent: Pick<
    DetectedHarnessInfo,
    | "harness"
    | "autoMirrorMode"
    | "autoMirror"
    | "supportsCrossAgentMirror"
    | "supportsNativeAutoMirror"
    | "pendingAntigravityRestart"
    | "mirroredSessionsCount"
  >,
  tr: TranslationBundle,
): string {
  const mode = resolveAutoMirrorMode(agent);
  const mirroredCount = agent.mirroredSessionsCount ?? 0;
  if (mode === "off") {
    return mirroredCount > 0
      ? tr.agents.autoMirrorOffRetainedHint(mirroredCount)
      : tr.agents.autoMirrorPausedHint;
  }
  if (mode === "cross-agent") {
    return tr.agents.autoMirrorScopeCrossAgent;
  }
  if (agent.harness === "antigravity") {
    return agent.pendingAntigravityRestart
      ? tr.agents.antigravityRestartPendingHint
      : tr.agents.autoMirrorScopeSameFamily;
  }
  return tr.agents.autoMirrorScopeSameHarness;
}

export function shouldShowMirrorToggle(
  agent: Pick<
    DetectedHarnessInfo,
    "harness" | "supportsNativeAutoMirror" | "supportsCrossAgentMirror"
  >,
): boolean {
  return resolveAutoMirrorSupportsNative(agent);
}

export function shouldShowMirrorBadge(
  agent: Pick<
    DetectedHarnessInfo,
    | "harness"
    | "autoMirrorMode"
    | "autoMirror"
    | "supportsNativeAutoMirror"
    | "supportsCrossAgentMirror"
    | "mirroredSessionsCount"
  >,
  progress?: AutoMirrorProgressEvent | null,
): boolean {
  if (progress && progress.active && progress.total > 0) {
    return true;
  }
  const mode = resolveAutoMirrorMode(agent);
  return mode !== "off" || (agent.mirroredSessionsCount ?? 0) > 0;
}

export function shouldShowMirrorSubrow(
  agent: Pick<
    DetectedHarnessInfo,
    | "harness"
    | "autoMirrorMode"
    | "autoMirror"
    | "supportsNativeAutoMirror"
    | "supportsCrossAgentMirror"
    | "mirroredSessionsCount"
  > & { enabled?: boolean },
  progress?: AutoMirrorProgressEvent | null,
): boolean {
  if (progress && progress.active && progress.total > 0) {
    return true;
  }
  const mode = resolveAutoMirrorMode(agent);
  const mirroredCount = agent.mirroredSessionsCount ?? 0;
  if (mode !== "off" || mirroredCount > 0) {
    return true;
  }
  return agent.enabled !== false && resolveAutoMirrorSupportsCrossAgent(agent);
}

export function formatClearAutoMirrorToast(
  report: ClearAutoMirrorReport,
  displayName: string,
  tr: TranslationBundle,
): { text: string; tone: "success" | "info" } {
  if (report.antigravityRunning) {
    return {
      text: tr.toasts.clearMirrorsAntigravityRunning(displayName),
      tone: "info",
    };
  }
  const freed = formatBytes(report.freedBytes);
  if (report.removedCount > 0 && report.keptModifiedCount > 0) {
    return {
      text: tr.toasts.clearMirrorsRemovedWithKept(
        displayName,
        report.removedCount,
        freed,
        report.keptModifiedCount,
      ),
      tone: "success",
    };
  }
  if (report.removedCount > 0) {
    return {
      text: tr.toasts.clearMirrorsRemoved(displayName, report.removedCount, freed),
      tone: "success",
    };
  }
  if (report.keptModifiedCount > 0) {
    return {
      text: tr.toasts.clearMirrorsOnlyKept(report.keptModifiedCount, displayName),
      tone: "info",
    };
  }
  return {
    text: tr.toasts.clearMirrorsNothing(displayName),
    tone: "info",
  };
}

interface AgentsViewProps {
  bootstrap: AppBootstrap | null;
  harnesses: DetectedHarnessInfo[];
  sessionCountsByHarness: Record<string, number>;
  mirrorProgressByHarness?: Partial<Record<HarnessType, AutoMirrorProgressEvent>>;
  tr: TranslationBundle;
  onToggleHarness: (harness: HarnessType, enabled: boolean) => Promise<void>;
  onSetAutoMirrorMode: (harness: HarnessType, mode: AutoMirrorMode) => Promise<void>;
  onRunAutoMirrorNow: (harness?: HarnessType) => Promise<AutoMirrorRunReport | null>;
  onClearAutoMirrors: (harness: HarnessType) => Promise<ClearAutoMirrorReport | null>;
  onRescanHarnesses: () => Promise<void>;
  onOpenAgentSessions: (harness: HarnessType) => void;
}

export function AgentsView({
  bootstrap,
  harnesses,
  sessionCountsByHarness,
  mirrorProgressByHarness,
  tr,
  onToggleHarness,
  onSetAutoMirrorMode,
  onRunAutoMirrorNow,
  onClearAutoMirrors,
  onRescanHarnesses,
  onOpenAgentSessions,
}: AgentsViewProps) {
  const [rescanning, setRescanning] = useState(false);
  const [toggling, setToggling] = useState<Partial<Record<HarnessType, boolean>>>({});
  const [togglingMirror, setTogglingMirror] = useState<Partial<Record<HarnessType, boolean>>>({});
  const [mirroringNow, setMirroringNow] = useState<Partial<Record<HarnessType, boolean>>>({});
  const [clearingMirror, setClearingMirror] = useState<Partial<Record<HarnessType, boolean>>>({});
  const [confirmingClear, setConfirmingClear] = useState<HarnessType | null>(null);
  const [openMenuHarness, setOpenMenuHarness] = useState<HarnessType | null>(null);
  const [batchState, setBatchState] = useState<{
    running: boolean;
    completed: number;
    total: number;
    currentName: string;
    mirroredTotal: number;
    failedCount: number;
  } | null>(null);
  const [showDisconnected, setShowDisconnected] = useState(false);
  const [showOtherSupported, setShowOtherSupported] = useState(false);
  const openMenuWrapRef = useRef<HTMLDivElement | null>(null);
  const mountedRef = useRef(true);
  const isZh = /[\u4e00-\u9fff]/.test(tr.agents.connectedHeading);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
    };
  }, []);

  useEffect(() => {
    if (!openMenuHarness) return;
    const onPointerDown = (e: MouseEvent) => {
      if (openMenuWrapRef.current && !openMenuWrapRef.current.contains(e.target as Node)) {
        setOpenMenuHarness(null);
      }
    };
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        setOpenMenuHarness(null);
      }
    };
    document.addEventListener("mousedown", onPointerDown);
    window.addEventListener("keydown", onKeyDown);
    return () => {
      document.removeEventListener("mousedown", onPointerDown);
      window.removeEventListener("keydown", onKeyDown);
    };
  }, [openMenuHarness]);

  const handleOverflowMenuKeyDown = (e: ReactKeyboardEvent<HTMLDivElement>) => {
    if (e.key === "Escape") {
      e.stopPropagation();
      setOpenMenuHarness(null);
      return;
    }
    if (e.key !== "ArrowDown" && e.key !== "ArrowUp") return;
    const items = Array.from(
      e.currentTarget.querySelectorAll<HTMLButtonElement>('[role="menuitem"]:not(:disabled)'),
    );
    if (items.length === 0) return;
    e.preventDefault();
    const cur = items.indexOf(document.activeElement as HTMLButtonElement);
    const delta = e.key === "ArrowDown" ? 1 : -1;
    const nextIdx =
      cur === -1 ? (delta > 0 ? 0 : items.length - 1) : (cur + delta + items.length) % items.length;
    items[nextIdx]?.focus();
  };

  const { connected, disconnected } = splitDetectedByConnection(
    harnesses,
    sessionCountsByHarness,
  );
  const { otherSupported } = splitCatalogAgents(harnesses, sessionCountsByHarness);

  const sortedConnected = [...connected].sort(
    (a, b) => (sessionCountsByHarness[b.harness] ?? 0) - (sessionCountsByHarness[a.harness] ?? 0),
  );
  const sortedDisconnected = [...disconnected].sort(
    (a, b) => (sessionCountsByHarness[b.harness] ?? 0) - (sessionCountsByHarness[a.harness] ?? 0),
  );

  const handleToggle = async (harness: HarnessType, nextEnabled: boolean) => {
    setConfirmingClear((prev) => (prev === harness ? null : prev));
    setToggling((prev) => ({ ...prev, [harness]: true }));
    try {
      await onToggleHarness(harness, nextEnabled);
    } finally {
      setToggling((prev) => ({ ...prev, [harness]: false }));
    }
  };

  const handleSetMode = async (harness: HarnessType, nextMode: AutoMirrorMode) => {
    setConfirmingClear((prev) => (prev === harness ? null : prev));
    setTogglingMirror((prev) => ({ ...prev, [harness]: true }));
    try {
      await onSetAutoMirrorMode(harness, nextMode);
    } finally {
      setTogglingMirror((prev) => ({ ...prev, [harness]: false }));
    }
  };

  const handleRunAutoMirror = async (harness: HarnessType) => {
    setConfirmingClear((prev) => (prev === harness ? null : prev));
    setMirroringNow((prev) => ({ ...prev, [harness]: true }));
    try {
      await onRunAutoMirrorNow(harness);
    } finally {
      setMirroringNow((prev) => ({ ...prev, [harness]: false }));
    }
  };

  const handleConfirmClearMirrors = async (harness: HarnessType) => {
    setClearingMirror((prev) => ({ ...prev, [harness]: true }));
    try {
      await onClearAutoMirrors(harness);
    } finally {
      setClearingMirror((prev) => ({ ...prev, [harness]: false }));
      setConfirmingClear((prev) => (prev === harness ? null : prev));
    }
  };

  const handleConfirmKeyDown = (e: ReactKeyboardEvent<HTMLButtonElement>, busy: boolean) => {
    if (e.key === "Escape" && !busy) {
      e.stopPropagation();
      setConfirmingClear(null);
    }
  };

  const handleRescan = async () => {
    setRescanning(true);
    try {
      await onRescanHarnesses();
    } finally {
      setRescanning(false);
    }
  };

  const eligibleMirrorAgents = sortedConnected.filter(
    (agent) => shouldShowMirrorToggle(agent) && resolveAutoMirrorMode(agent) !== "off",
  );
  const batchMirroring = Boolean(batchState?.running);

  const handleMirrorAll = async () => {
    if (batchMirroring || eligibleMirrorAgents.length === 0) return;
    setOpenMenuHarness(null);
    setConfirmingClear(null);
    const targets = [...eligibleMirrorAgents];
    let mirroredTotal = 0;
    let failedCount = 0;

    setBatchState({
      running: true,
      completed: 0,
      total: targets.length,
      currentName: targets[0]?.displayName || getHarnessMeta(targets[0].harness).displayName,
      mirroredTotal: 0,
      failedCount: 0,
    });

    for (let i = 0; i < targets.length; i += 1) {
      if (!mountedRef.current) return;
      const agent = targets[i];
      const name = agent.displayName || getHarnessMeta(agent.harness).displayName;
      setBatchState({
        running: true,
        completed: i,
        total: targets.length,
        currentName: name,
        mirroredTotal,
        failedCount,
      });
      setMirroringNow((prev) => ({ ...prev, [agent.harness]: true }));
      try {
        const report = await onRunAutoMirrorNow(agent.harness);
        if (report) {
          mirroredTotal += report.mirroredCount;
          failedCount += report.failedCount;
        }
      } catch {
        failedCount += 1;
      } finally {
        if (mountedRef.current) {
          setMirroringNow((prev) => ({ ...prev, [agent.harness]: false }));
        }
      }
    }

    if (mountedRef.current) {
      setBatchState({
        running: false,
        completed: targets.length,
        total: targets.length,
        currentName: "",
        mirroredTotal,
        failedCount,
      });
    }
  };

  const hasAnyInstalled = sortedConnected.length > 0 || sortedDisconnected.length > 0;

  return (
    <div className="page-scroll mg-view mg-view-agents">
      <div className="page-wrap">
        <div className="page-header">
          <div>
            <h1 className="page-title">{tr.agents.title}</h1>
            <p className="page-subtitle">
              {isZh
                ? "开启接入自动备份，按工具切换本地写回模式"
                : "Connect to auto-backup encrypted, and pick each tool's local write-back mode"}
            </p>
          </div>
          <div className="mg-header-actions">
            <button
              type="button"
              className="btn mg-btn-surface chrome"
              data-kubai-trigger=""
              disabled={rescanning || batchMirroring}
              onClick={() => void handleRescan()}
            >
              {rescanning && <IconSync size={13} className="spin" />}
              <span>{tr.agents.rescan}</span>
            </button>
            {eligibleMirrorAgents.length > 0 && (
              <button
                type="button"
                className="btn btn-primary mg-btn-cta chrome"
                data-kubai-trigger=""
                disabled={batchMirroring || rescanning}
                aria-label={isZh ? "全部立即镜像" : "Mirror All Now"}
                onClick={() => void handleMirrorAll()}
              >
                {batchMirroring && <IconSync size={13} className="spin" />}
                <span>
                  {batchMirroring && batchState
                    ? isZh
                      ? `镜像中 ${batchState.completed + 1}/${batchState.total}…`
                      : `Mirroring ${batchState.completed + 1}/${batchState.total}…`
                    : isZh
                      ? "全部立即镜像"
                      : "Mirror All Now"}
                </span>
              </button>
            )}
          </div>
        </div>

        {batchState && (
          <div className="mg-batch-status tabular" role="status" aria-live="polite">
            <span className="mg-batch-status-main">
              {batchState.running ? (
                <IconSync size={13} className="spin mg-batch-status-icon" />
              ) : (
                <IconCheck size={13} className="mg-batch-status-icon" />
              )}
              <span>
                {batchState.running
                  ? isZh
                    ? `正在镜像 ${batchState.currentName}（${batchState.completed + 1}/${batchState.total}）…`
                    : `Mirroring ${batchState.currentName} (${batchState.completed + 1}/${batchState.total})…`
                  : batchState.mirroredTotal > 0
                    ? isZh
                      ? `已完成全部镜像：共检查 ${batchState.total} 个 Agent，写入 ${batchState.mirroredTotal} 个会话${batchState.failedCount > 0 ? `（${batchState.failedCount} 个跳过）` : ""}`
                      : `Finished mirroring ${batchState.total} agents: ${batchState.mirroredTotal} sessions written${batchState.failedCount > 0 ? ` (${batchState.failedCount} skipped)` : ""}`
                    : isZh
                      ? `已检查全部 ${batchState.total} 个 Agent，本地镜像均为最新`
                      : `Checked all ${batchState.total} agents — local mirrors are already up to date`}
              </span>
            </span>
            {!batchState.running && (
              <button
                type="button"
                className="icon-btn plain chrome"
                aria-label={isZh ? "关闭提示" : "Dismiss"}
                onClick={() => setBatchState(null)}
              >
                <IconX size={11} />
              </button>
            )}
          </div>
        )}

        {!hasAnyInstalled ? (
          <div className="list">
            <div className="empty-state">
              <div className="empty-state-title">{tr.agents.noInstalledTitle}</div>
              <div className="empty-state-desc">{tr.agents.noInstalledDesc}</div>
            </div>
          </div>
        ) : (
          <>
            {/* Tier 1: Connected Agents — Independent Borderless Rows (Zero Outer Wireframe Container) */}
            <section>
              {sortedConnected.length === 0 ? (
                <div className="list">
                  <div className="list-row" style={{ color: "var(--mg-muted)", fontSize: 13 }}>
                    {tr.agents.emptyConnectedHint}
                  </div>
                </div>
              ) : (
                <>
                  <div className="mg-agent-list-head" aria-hidden="true">
                    <span className="tabular">
                      {isZh
                        ? `已接入 (${sortedConnected.length})`
                        : `Connected (${sortedConnected.length})`}
                    </span>
                    <span className="mg-agent-list-head-right">
                      <span className="mg-head-col-mode">
                        {isZh ? "写回模式" : "Write-back"}
                      </span>
                      <span className="mg-head-col-action">
                        {isZh ? "操作" : "Action"}
                      </span>
                      <span className="mg-head-col-more" />
                      <span className="mg-head-col-connect">
                        {isZh ? "接入" : "Connect"}
                      </span>
                    </span>
                  </div>
                  <div className="mg-agent-list">
                  {sortedConnected.map((agent) => {
                    const vis = getHarnessMeta(agent.harness);
                    const name = agent.displayName || vis.displayName;
                    const count = sessionCountsByHarness[agent.harness] ?? 0;
                    const busy = Boolean(toggling[agent.harness]);
                    const mirrorBusy = Boolean(togglingMirror[agent.harness]);
                    const runBusy = Boolean(mirroringNow[agent.harness]);
                    const clearBusy = Boolean(clearingMirror[agent.harness]);
                    const progress = mirrorProgressByHarness?.[agent.harness] ?? null;
                    const progressActive = Boolean(
                      progress && progress.active && progress.total > 0,
                    );
                    const supportsCrossAgent = resolveAutoMirrorSupportsCrossAgent(agent);
                    const showToggle = shouldShowMirrorToggle(agent);
                    const mode = resolveAutoMirrorMode(agent);
                    const mirroredCount = agent.mirroredSessionsCount ?? 0;
                    const isConfirmingClear =
                      confirmingClear === agent.harness && mirroredCount > 0;
                    const isCrossAgent = mode === "cross-agent";
                    const isSameHarness = mode === "same-harness";
                    const isRestartPending =
                      agent.harness === "antigravity" &&
                      Boolean(agent.pendingAntigravityRestart) &&
                      mode !== "off";
                    const scopeCopy = getAutoMirrorScopeCopy(agent, tr);
                    const isMenuOpen = openMenuHarness === agent.harness;

                    const showRowBadge =
                      shouldShowMirrorBadge(agent, progress) &&
                      (progressActive || mirroredCount > 0);
                    const showElevatedSubrow =
                      shouldShowMirrorSubrow(agent, progress) &&
                      (isConfirmingClear || isRestartPending);

                    const mainToggleChecked = supportsCrossAgent
                      ? isCrossAgent
                      : isSameHarness;
                    const mainToggleNextMode: AutoMirrorMode = supportsCrossAgent
                      ? isCrossAgent
                        ? "same-harness"
                        : "cross-agent"
                      : isSameHarness
                        ? "off"
                        : "same-harness";

                    let badgeClass = "agent-mirror-badge tabular ";
                    let badgeLabel = "";
                    if (progressActive && progress) {
                      badgeClass += "syncing";
                      badgeLabel = tr.agents.autoMirrorProgressBadge(
                        progress.completed,
                        progress.total,
                      );
                    } else if (isCrossAgent) {
                      badgeClass += "mirrored cross-agent";
                      badgeLabel = tr.agents.autoMirrorMirroredBadge(mirroredCount);
                    } else if (isSameHarness) {
                      badgeClass += "mirrored same-harness";
                      badgeLabel = tr.agents.autoMirrorMirroredBadge(mirroredCount);
                    } else {
                      badgeClass += "mirrored retained";
                      badgeLabel = tr.agents.autoMirrorRetainedBadge(mirroredCount);
                    }

                    const countLabel =
                      count > 0
                        ? isZh
                          ? `${count} 会话`
                          : `${count} sessions`
                        : isZh
                          ? "静默监听中"
                          : "Listening";

                    const conciseScopeSubtitle =
                      showToggle && mode === "off" && mirroredCount > 0
                        ? isZh
                          ? `已保留 ${mirroredCount} 个未修改副本`
                          : `${mirroredCount} mirrored copies kept`
                        : null;

                    const modeSegmentTip = {
                      off: isZh
                        ? "仅备份本机对话，不自动写回其他设备的会话"
                        : "Back up local sessions only — do not write remote sessions back",
                      sameHarness: isZh
                        ? "自动把其他电脑上同一工具的会话写回本地"
                        : "Automatically write same-tool sessions from other devices locally",
                      crossAgent: supportsCrossAgent
                        ? isZh
                          ? "同时把其他 AI 工具的会话转换格式写回本工具"
                          : "Also convert and mirror sessions from other AI agents into this tool"
                        : isZh
                          ? "原生二进制格式暂不支持跨 Agent 自动写入"
                          : "Native binary format does not support cross-agent mirroring",
                    };

                    const restartBannerText =
                      mirroredCount > 0
                        ? isZh
                          ? `已镜像 ${mirroredCount} 个新会话，重启 Antigravity 后即可在列表中看到`
                          : `Mirrored ${mirroredCount} new sessions — restart Antigravity to see them in the list`
                        : tr.agents.antigravityRestartPendingHint;

                    const pathTip = agent.dataDir
                      ? shortenHomePath(agent.dataDir, bootstrap?.humaHome)
                      : undefined;

                    return (
                      <div
                        key={agent.harness}
                        data-harness={agent.harness}
                        data-auto-mirror-mode={mode}
                        className={`agent-connect-row connected${
                          mode !== "off" ? " has-automirror" : ""
                        }${showElevatedSubrow ? " has-mirror-subrow" : ""}${
                          isMenuOpen ? " is-menu-open" : ""
                        }`}
                        title={pathTip}
                      >
                        <div className="agent-connect-row-top">
                          <div className="agent-connect-main">
                            <div className="mg-agent-icon-box" aria-hidden="true">
                              <AgentIcon harness={agent.harness} variant="bare" size={22} />
                            </div>
                            <div className="agent-connect-copy">
                              <div className="agent-connect-name-row">
                                <span className="agent-connect-name truncate">{name}</span>
                                {showRowBadge && (
                                  <span className={badgeClass}>
                                    {progressActive && <IconSync size={10} className="spin" />}
                                    <span>{badgeLabel}</span>
                                  </span>
                                )}
                              </div>
                              <div
                                className="agent-connect-status tabular"
                                title={scopeCopy}
                              >
                                <span className="truncate agent-mirror-scope-text">
                                  {countLabel}
                                  {conciseScopeSubtitle ? ` · ${conciseScopeSubtitle}` : ""}
                                </span>
                              </div>
                            </div>
                          </div>

                          <div className="agent-connect-actions">
                            {showToggle ? (
                              <>
                                <div
                                  className="agent-mode-seg"
                                  role="radiogroup"
                                  aria-label={
                                    isZh ? `${name} 本地写回模式` : `${name} local write-back mode`
                                  }
                                >
                                  <button
                                    type="button"
                                    role="radio"
                                    aria-checked={mode === "off"}
                                    aria-label={isZh ? `${name} 仅备份` : `${name} Backup only`}
                                    title={modeSegmentTip.off}
                                    disabled={busy || mirrorBusy || clearBusy}
                                    className={`agent-mode-opt chrome${
                                      mode === "off" ? " is-active is-neutral" : ""
                                    }`}
                                    onClick={() => {
                                      if (mode !== "off") {
                                        void handleSetMode(agent.harness, "off");
                                      }
                                    }}
                                  >
                                    {isZh ? "仅备份" : "Backup"}
                                  </button>
                                  <button
                                    type="button"
                                    role="radio"
                                    aria-checked={mode === "same-harness"}
                                    aria-label={
                                      isZh ? `${name} 同工具同步` : `${name} Same-tool sync`
                                    }
                                    title={modeSegmentTip.sameHarness}
                                    disabled={busy || mirrorBusy || clearBusy}
                                    className={`agent-mode-opt chrome${
                                      mode === "same-harness" ? " is-active is-live" : ""
                                    }`}
                                    onClick={() => {
                                      if (mode !== "same-harness") {
                                        void handleSetMode(agent.harness, "same-harness");
                                      }
                                    }}
                                  >
                                    {isZh ? "同工具" : "Same"}
                                  </button>
                                  <button
                                    type="button"
                                    role="radio"
                                    aria-checked={mode === "cross-agent"}
                                    aria-label={
                                      isZh ? `${name} 跨 Agent 镜像` : `${name} Cross-Agent mirror`
                                    }
                                    title={modeSegmentTip.crossAgent}
                                    disabled={!supportsCrossAgent || busy || mirrorBusy || clearBusy}
                                    className={`agent-mode-opt chrome${
                                      mode === "cross-agent" ? " is-active is-blue" : ""
                                    }${!supportsCrossAgent ? " is-unsupported" : ""}`}
                                    onClick={() => {
                                      if (supportsCrossAgent && mode !== "cross-agent") {
                                        void handleSetMode(agent.harness, "cross-agent");
                                      }
                                    }}
                                  >
                                    {isZh ? "跨 Agent" : "Cross"}
                                  </button>
                                </div>

                                <button
                                  type="button"
                                  className={`agent-mirror-now-btn chrome${
                                    runBusy || progressActive ? " is-active" : ""
                                  }`}
                                  data-kubai-trigger=""
                                  aria-label={tr.agents.autoMirrorNowAria(name)}
                                  disabled={
                                    mode === "off" ||
                                    runBusy ||
                                    progressActive ||
                                    clearBusy ||
                                    mirrorBusy ||
                                    busy
                                  }
                                  onClick={() => void handleRunAutoMirror(agent.harness)}
                                >
                                  {(runBusy || progressActive) && (
                                    <IconSync size={11} className="spin" />
                                  )}
                                  <span>
                                    {runBusy || progressActive
                                      ? tr.agents.autoMirrorRunning
                                      : tr.agents.autoMirrorNow}
                                  </span>
                                </button>
                              </>
                            ) : (
                              <span
                                className="mg-handoff-hint"
                                title={
                                  isZh
                                    ? "自动加密备份；可在会话页导出 HANDOFF.md 交接给其他工具"
                                    : "Auto-encrypted backup; export HANDOFF.md from Sessions"
                                }
                              >
                                {isZh ? "仅备份 · HANDOFF" : "Backup · HANDOFF"}
                              </span>
                            )}

                            <div
                              className="sp-overflow-wrap"
                              ref={isMenuOpen ? openMenuWrapRef : undefined}
                            >
                              <button
                                type="button"
                                className="sp-overflow-trigger chrome"
                                data-kubai-trigger=""
                                aria-haspopup="menu"
                                aria-expanded={isMenuOpen}
                                aria-label={
                                  isZh ? `${name} 更多操作` : `More actions for ${name}`
                                }
                                disabled={busy || clearBusy}
                                onClick={() =>
                                  setOpenMenuHarness((prev) =>
                                    prev === agent.harness ? null : agent.harness,
                                  )
                                }
                              >
                                <IconMoreHorizontal size={16} />
                              </button>

                              {isMenuOpen && (
                                <div
                                  className="sp-overflow-menu"
                                  role="menu"
                                  aria-label={
                                    isZh ? `${name} 操作菜单` : `${name} actions`
                                  }
                                  onKeyDown={handleOverflowMenuKeyDown}
                                >
                                  <button
                                    type="button"
                                    role="menuitem"
                                    className="sp-overflow-item chrome"
                                    onClick={() => {
                                      setOpenMenuHarness(null);
                                      onOpenAgentSessions(agent.harness);
                                    }}
                                  >
                                    <span className="sp-overflow-item-main">
                                      <IconChevronRight size={13} />
                                      <span>{tr.agents.viewSessions}</span>
                                    </span>
                                  </button>

                                  {showToggle && (
                                    <button
                                      type="button"
                                      role="menuitem"
                                      className="sp-overflow-item chrome"
                                      disabled={busy || mirrorBusy || clearBusy}
                                      onClick={() => {
                                        setOpenMenuHarness(null);
                                        void handleSetMode(agent.harness, mainToggleNextMode);
                                      }}
                                    >
                                      <span className="sp-overflow-item-main">
                                        <IconLayers size={13} />
                                        <span>
                                          {supportsCrossAgent
                                            ? isCrossAgent
                                              ? isZh
                                                ? "关闭跨 Agent 镜像"
                                                : "Disable Cross-Agent Mirror"
                                              : isZh
                                                ? "切换跨 Agent 镜像"
                                                : "Enable Cross-Agent Mirror"
                                            : isSameHarness
                                              ? isZh
                                                ? "关闭自动镜像"
                                                : "Pause Auto-Mirror"
                                              : isZh
                                                ? "开启自动镜像"
                                                : "Enable Auto-Mirror"}
                                        </span>
                                      </span>
                                      {mainToggleChecked && <IconCheck size={12} />}
                                    </button>
                                  )}

                                  {showToggle && mode !== "off" && (
                                    <button
                                      type="button"
                                      role="menuitem"
                                      className="sp-overflow-item chrome"
                                      disabled={
                                        runBusy || progressActive || clearBusy || mirrorBusy || busy
                                      }
                                      onClick={() => {
                                        setOpenMenuHarness(null);
                                        void handleRunAutoMirror(agent.harness);
                                      }}
                                    >
                                      <span className="sp-overflow-item-main">
                                        <IconSync size={13} />
                                        <span>{tr.agents.autoMirrorNow}</span>
                                      </span>
                                    </button>
                                  )}

                                  {supportsCrossAgent && mode !== "off" && (
                                    <button
                                      type="button"
                                      role="menuitem"
                                      className="sp-overflow-item chrome agent-mirror-pause-btn"
                                      aria-label={tr.agents.pauseLocalSyncAria(name)}
                                      title={tr.agents.pauseLocalSyncTooltip}
                                      disabled={runBusy || clearBusy || mirrorBusy || busy}
                                      onClick={() => {
                                        setOpenMenuHarness(null);
                                        void handleSetMode(agent.harness, "off");
                                      }}
                                    >
                                      <span className="sp-overflow-item-main">
                                        <IconPause size={12} />
                                        <span>{tr.agents.pauseLocalSync}</span>
                                      </span>
                                    </button>
                                  )}

                                  {supportsCrossAgent && mode === "off" && (
                                    <button
                                      type="button"
                                      role="menuitem"
                                      className="sp-overflow-item chrome"
                                      disabled={clearBusy || mirrorBusy || busy}
                                      onClick={() => {
                                        setOpenMenuHarness(null);
                                        void handleSetMode(agent.harness, "same-harness");
                                      }}
                                    >
                                      <span className="sp-overflow-item-main">
                                        <IconPlay size={12} />
                                        <span>{isZh ? "恢复落盘" : "Resume Local Mirror"}</span>
                                      </span>
                                    </button>
                                  )}

                                  {mirroredCount > 0 && (
                                    <>
                                      <div className="sp-overflow-divider" role="separator" />
                                      <button
                                        type="button"
                                        role="menuitem"
                                        className="sp-overflow-item is-danger chrome agent-mirror-clear-btn"
                                        aria-label={tr.agents.clearMirrorsAria(name)}
                                        title={tr.agents.clearMirrorsTooltip}
                                        disabled={runBusy || clearBusy || mirrorBusy || busy}
                                        onClick={() => {
                                          setOpenMenuHarness(null);
                                          setConfirmingClear(agent.harness);
                                        }}
                                      >
                                        <span className="sp-overflow-item-main">
                                          <IconTrashMini />
                                          <span>{isZh ? "清理本地镜像" : "Clean Local Mirrors"}</span>
                                        </span>
                                      </button>
                                    </>
                                  )}
                                </div>
                              )}
                            </div>

                            <button
                              type="button"
                              role="switch"
                              aria-checked={true}
                              aria-label={name}
                              disabled={busy || clearBusy}
                              className="mac-switch on chrome"
                              onClick={() => void handleToggle(agent.harness, false)}
                            >
                              <span className="mac-switch-thumb" />
                            </button>
                          </div>
                        </div>

                        {showElevatedSubrow && (
                          <div
                            className={`agent-mirror-subrow${
                              isConfirmingClear ? " is-confirming" : ""
                            }${isRestartPending && !isConfirmingClear ? " is-restart-pending" : ""}`}
                          >
                            {isConfirmingClear ? (
                              <>
                                <div
                                  className="agent-mirror-scope"
                                  title={tr.agents.clearMirrorsTooltip}
                                >
                                  <span
                                    className="agent-mirror-scope-dot confirm"
                                    aria-hidden="true"
                                  />
                                  <span className="agent-mirror-scope-text confirm">
                                    {tr.agents.clearMirrorsConfirmHint}
                                  </span>
                                </div>

                                <div className="agent-mirror-subrow-actions">
                                  <button
                                    type="button"
                                    className="agent-mirror-confirm-btn chrome"
                                    aria-label={tr.agents.clearMirrorsConfirmAria(name)}
                                    title={tr.agents.clearMirrorsTooltip}
                                    disabled={clearBusy || mirrorBusy || busy}
                                    onClick={() => void handleConfirmClearMirrors(agent.harness)}
                                    onKeyDown={(e) => handleConfirmKeyDown(e, clearBusy)}
                                  >
                                    {clearBusy ? (
                                      <IconSync size={11} className="spin" />
                                    ) : (
                                      <IconTrashMini />
                                    )}
                                    <span>
                                      {clearBusy
                                        ? tr.agents.clearMirrorsRunning
                                        : tr.agents.clearMirrorsConfirm}
                                    </span>
                                  </button>
                                  <button
                                    type="button"
                                    className="agent-mirror-cancel-btn chrome"
                                    aria-label={tr.agents.clearMirrorsCancelAria(name)}
                                    disabled={clearBusy}
                                    onClick={() => setConfirmingClear(null)}
                                    onKeyDown={(e) => handleConfirmKeyDown(e, clearBusy)}
                                  >
                                    {tr.agents.clearMirrorsCancel}
                                  </button>
                                </div>
                              </>
                            ) : (
                              <div
                                className="agent-mirror-scope restart-pending"
                                role="status"
                                title={tr.agents.antigravityRestartPendingHint}
                              >
                                <span
                                  className="agent-mirror-scope-dot restart"
                                  aria-hidden="true"
                                />
                                <span className="agent-mirror-scope-text restart">
                                  {restartBannerText}
                                </span>
                              </div>
                            )}
                          </div>
                        )}
                      </div>
                    );
                  })}
                  </div>
                </>
              )}
            </section>

            {/* Collapsible Section Divider + Tier 2: Not Connected (未接入) */}
            {sortedDisconnected.length > 0 && (
              <section style={{ display: "flex", flexDirection: "column", gap: 12 }}>
                <div className="agents-divider-bar">
                  <span className="agents-divider-line" aria-hidden="true" />
                  <button
                    type="button"
                    className="agents-divider-btn chrome tabular"
                    aria-expanded={showDisconnected}
                    onClick={() => setShowDisconnected((v) => !v)}
                  >
                    <span>
                      {showDisconnected
                        ? tr.agents.collapseDisconnected
                        : tr.agents.expandDisconnected(sortedDisconnected.length)}
                    </span>
                    {showDisconnected ? <IconChevronUp size={12} /> : <IconChevronDown size={12} />}
                  </button>
                  <span className="agents-divider-line" aria-hidden="true" />
                </div>

                {showDisconnected && (
                  <div className="mg-agent-list">
                    {sortedDisconnected.map((agent) => {
                      const vis = getHarnessMeta(agent.harness);
                      const name = agent.displayName || vis.displayName;
                      const busy = Boolean(toggling[agent.harness]);
                      const clearBusy = Boolean(clearingMirror[agent.harness]);
                      const mirroredCount = agent.mirroredSessionsCount ?? 0;
                      const hasRetainedMirrors = mirroredCount > 0;
                      const isConfirmingClear =
                        confirmingClear === agent.harness && hasRetainedMirrors;
                      const offRetainedHint = hasRetainedMirrors
                        ? tr.agents.autoMirrorOffRetainedHint(mirroredCount)
                        : "";
                      const pathTip = agent.dataDir
                        ? shortenHomePath(agent.dataDir, bootstrap?.humaHome)
                        : undefined;

                      return (
                        <div
                          key={agent.harness}
                          data-harness={agent.harness}
                          className={`agent-connect-row disconnected${
                            hasRetainedMirrors ? " has-mirror-subrow" : ""
                          }`}
                          title={pathTip}
                        >
                          <div className="agent-connect-row-top">
                            <div className="agent-connect-main">
                              <div className="mg-agent-icon-box" aria-hidden="true">
                                <AgentIcon harness={agent.harness} variant="bare" size={22} />
                              </div>
                              <div className="agent-connect-copy">
                                <div className="agent-connect-name-row">
                                  <span className="agent-connect-name truncate">{name}</span>
                                  {hasRetainedMirrors && (
                                    <span className="agent-mirror-badge tabular mirrored retained">
                                      <span>
                                        {tr.agents.autoMirrorRetainedBadge(mirroredCount)}
                                      </span>
                                    </span>
                                  )}
                                </div>
                                <div className="agent-connect-status">
                                  <span className="truncate">
                                    {tr.agents.disconnectedStatus}
                                  </span>
                                </div>
                              </div>
                            </div>

                            <div className="agent-connect-actions">
                              <button
                                type="button"
                                role="switch"
                                aria-checked={false}
                                aria-label={name}
                                disabled={busy || clearBusy}
                                className="mac-switch chrome"
                                onClick={() => void handleToggle(agent.harness, true)}
                              >
                                <span className="mac-switch-thumb" />
                              </button>
                            </div>
                          </div>

                          {hasRetainedMirrors && (
                            <div
                              className={`agent-mirror-subrow${
                                isConfirmingClear ? " is-confirming" : " is-retained-only"
                              }`}
                            >
                              {isConfirmingClear ? (
                                <>
                                  <div
                                    className="agent-mirror-scope"
                                    title={tr.agents.clearMirrorsTooltip}
                                  >
                                    <span
                                      className="agent-mirror-scope-dot confirm"
                                      aria-hidden="true"
                                    />
                                    <span className="agent-mirror-scope-text confirm">
                                      {tr.agents.clearMirrorsConfirmHint}
                                    </span>
                                  </div>
                                  <div className="agent-mirror-subrow-actions">
                                    <button
                                      type="button"
                                      className="agent-mirror-confirm-btn chrome"
                                      aria-label={tr.agents.clearMirrorsConfirmAria(name)}
                                      title={tr.agents.clearMirrorsTooltip}
                                      disabled={clearBusy || busy}
                                      onClick={() =>
                                        void handleConfirmClearMirrors(agent.harness)
                                      }
                                      onKeyDown={(e) => handleConfirmKeyDown(e, clearBusy)}
                                    >
                                      {clearBusy ? (
                                        <IconSync size={11} className="spin" />
                                      ) : (
                                        <IconTrashMini />
                                      )}
                                      <span>
                                        {clearBusy
                                          ? tr.agents.clearMirrorsRunning
                                          : tr.agents.clearMirrorsConfirm}
                                      </span>
                                    </button>
                                    <button
                                      type="button"
                                      className="agent-mirror-cancel-btn chrome"
                                      aria-label={tr.agents.clearMirrorsCancelAria(name)}
                                      disabled={clearBusy}
                                      onClick={() => setConfirmingClear(null)}
                                      onKeyDown={(e) => handleConfirmKeyDown(e, clearBusy)}
                                    >
                                      {tr.agents.clearMirrorsCancel}
                                    </button>
                                  </div>
                                </>
                              ) : (
                                <>
                                  <div className="agent-mirror-scope" title={offRetainedHint}>
                                    <span
                                      className="agent-mirror-scope-dot retained"
                                      aria-hidden="true"
                                    />
                                    <span className="agent-mirror-scope-text">
                                      {offRetainedHint}
                                    </span>
                                  </div>
                                  <div className="agent-mirror-subrow-actions">
                                    <button
                                      type="button"
                                      className="agent-mirror-clear-btn chrome"
                                      aria-label={tr.agents.clearMirrorsAria(name)}
                                      title={tr.agents.clearMirrorsTooltip}
                                      disabled={clearBusy || busy}
                                      onClick={() => setConfirmingClear(agent.harness)}
                                    >
                                      <IconTrashMini />
                                      <span>{tr.agents.clearCopies}</span>
                                    </button>
                                  </div>
                                </>
                              )}
                            </div>
                          )}
                        </div>
                      );
                    })}
                  </div>
                )}
              </section>
            )}
          </>
        )}

        {/* Collapsed Disclosure for Other Uninstalled Supported Agents */}
        {otherSupported.length > 0 && (
          <div className="list">
            <button
              type="button"
              className="list-row list-row-btn disclosure-row chrome"
              aria-expanded={showOtherSupported}
              onClick={() => setShowOtherSupported((v) => !v)}
            >
              <span style={{ display: "inline-flex", alignItems: "center", gap: 7, minWidth: 0 }}>
                {showOtherSupported ? <IconChevronDown size={12} /> : <IconChevronRight size={12} />}
                <span className="tabular">
                  {showOtherSupported
                    ? tr.settings.hideOtherSupportedAgents(otherSupported.length)
                    : tr.settings.showOtherSupportedAgents(otherSupported.length)}
                </span>
              </span>
            </button>

            {showOtherSupported &&
              otherSupported.map((agent) => {
                const vis = getHarnessMeta(agent.harness);
                const pathTip = agent.dataDir
                  ? shortenHomePath(agent.dataDir, bootstrap?.humaHome)
                  : undefined;
                return (
                  <div
                    key={agent.harness}
                    className="list-row agent-row-compact disclosure-item"
                    title={pathTip}
                  >
                    <div style={{ display: "flex", alignItems: "center", gap: 11, minWidth: 0 }}>
                      <AgentIcon harness={agent.harness} variant="badge" size={18} />
                      <span className="truncate" style={{ fontWeight: 500, color: "var(--fg-2)" }}>
                        {agent.displayName || vis.displayName}
                      </span>
                    </div>
                    <span className="pill">{tr.overview.notDetected}</span>
                  </div>
                );
              })}
          </div>
        )}
      </div>
    </div>
  );
}
