import React, { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import "../styles/sessions-history-spotify.css";
import { AgentIcon } from "../components/AgentIcon.tsx";
import { AgentSelect } from "../components/AgentSelect.tsx";
import {
  IconAlert,
  IconArrowUpRight,
  IconBranch,
  IconCamera,
  IconCheck,
  IconChevronDown,
  IconChevronRight,
  IconCloudDownload,
  IconDownload,
  IconFolder,
  IconFolderExport,
  IconLayers,
  IconSearch,
  IconShieldCheck,
  IconSync,
  IconSynthesize,
  IconX,
} from "../components/Icons.tsx";
import { filterDetectedAgents, shortenHomePath } from "../lib/agent-icons-data.ts";
import {
  formatBytes,
  formatRelativeTime,
  formatShortClock,
  getHarnessMeta,
  type TranslationBundle,
} from "../lib/i18n.ts";
import { formatIpcError, humaApi } from "../lib/ipc.ts";
import { computeScrollTopForIndex, computeVisibleWindow } from "../lib/list-window.ts";
import {
  buildLocalDeviceSet,
  buildSessionHeadTree,
  countSessionHeads,
  flattenSessionHeadTree,
  formatHeadLabel,
  formatRemoteDeviceLabel,
  hasUnhydratedHeads,
  matchesSessionDeviceFilter,
  normalizeSessionTimelineCommit,
  resolveActiveHead,
  resolveSessionDeviceOrigin,
  type SessionDeviceFilter,
} from "../lib/session-helpers.ts";
import type {
  CheckoutResult,
  DetectedHarnessInfo,
  DlpAuditEvent,
  HarnessType,
  ListSessionsResult,
  LiveSyncState,
  Locale,
  SearchSessionsResult,
  SessionDetail,
  SessionHeadSummary,
} from "../lib/types.ts";

export interface UnifiedSessionRow {
  key: string;
  sessionId?: string;
  projectFingerprint: string;
  projectName: string;
  slug: string;
  title: string;
  harness: HarnessType;
  state: LiveSyncState;
  turnsCount: number;
  mergesCount: number;
  headCount: number;
  heads: SessionHeadSummary[];
  dlpRedactionsCount: number;
  hasUnhydratedMirror: boolean;
  updatedAt: string;
  updatedAtMs: number;
  conversationId: string | null;
  isUntrackedLive: boolean;
  originDeviceId: string | null;
  isFromRemoteOrigin: boolean;
  isCrossDevice: boolean;
  remoteDeviceIds: string[];
  primaryRemoteDevice: string | null;
}

interface SessionsViewProps {
  sessionsData: ListSessionsResult | null;
  harnesses: DetectedHarnessInfo[];
  selectedAgent: HarnessType | "all";
  selectedSessionKey: string | null;
  localDeviceId?: string | null;
  localDeviceName?: string | null;
  deviceFilter?: SessionDeviceFilter;
  locale: Locale;
  tr: TranslationBundle;
  onSelectAgent: (agent: HarnessType | "all") => void;
  onSelectDeviceFilter?: (filter: SessionDeviceFilter) => void;
  onSelectSessionKey: (key: string | null) => void;
  onJumpToCommit: (shaOrShort: string) => void;
  onSnapshotSession: (row: UnifiedSessionRow) => Promise<void>;
  onCopyText: (text: string) => void;
  onNotify: (msg: string, tone?: "info" | "success" | "error") => void;
  refreshToken: number;
}

const POPULAR_CROSS_IMPORT_TARGETS: HarnessType[] = [
  "antigravity",
  "claude-code",
  "codex",
  "opencode",
  "cursor",
  "gemini-cli",
  "pi",
  "agy-cli",
  "kimi",
  "cline",
  "droid",
  "qoder",
  "codebuddy",
  "workbuddy",
  "t3code",
];

function formatSessionProjectLabel(projectName: string): string {
  const shortened = shortenHomePath(projectName);
  if (shortened.includes("/") || shortened.includes("\\")) {
    const trimmed = shortened.replace(/[\\/]+$/, "");
    const parts = trimmed.split(/[\\/]/).filter(Boolean);
    return parts[parts.length - 1] || shortened;
  }
  return shortened;
}

type DetailTab = "merges" | "overview" | "restore";
type RestoreMode = "native" | "handoff" | "cross";

export const SESSION_ROW_GAP = 4;
const SESSION_LIST_OVERSCAN = 16;
const SESSION_LIST_INITIAL_FALLBACK_COUNT = 40;

export interface SessionRowGeometry {
  rowHeight: number;
  rowPitch: number;
  gap: number;
}

export function hasRowExtraBadges(
  row: Pick<
    UnifiedSessionRow,
    | "isCrossDevice"
    | "primaryRemoteDevice"
    | "headCount"
    | "dlpRedactionsCount"
    | "hasUnhydratedMirror"
  >,
): boolean {
  return (
    (row.isCrossDevice && Boolean(row.primaryRemoteDevice)) ||
    row.headCount > 1 ||
    row.dlpRedactionsCount > 0 ||
    row.hasUnhydratedMirror
  );
}

export function computeSessionRowGeometry(params: {
  hasAnyBadgeRow: boolean;
  hasSearchQuery: boolean;
}): SessionRowGeometry {
  const { hasAnyBadgeRow, hasSearchQuery } = params;
  const rowHeight =
    hasAnyBadgeRow && hasSearchQuery
      ? 140
      : hasAnyBadgeRow || hasSearchQuery
        ? 118
        : 96;
  return {
    rowHeight,
    rowPitch: rowHeight + SESSION_ROW_GAP,
    gap: SESSION_ROW_GAP,
  };
}

function lookupFtsSnippet(
  row: Pick<UnifiedSessionRow, "key" | "sessionId" | "projectFingerprint" | "slug">,
  ftsSnippetByKey: Map<string, string>,
): string | null {
  if (ftsSnippetByKey.size === 0) return null;
  if (row.sessionId) {
    const byId = ftsSnippetByKey.get(`id:${row.sessionId}`);
    if (byId) return byId;
  }
  const bySlug = ftsSnippetByKey.get(`key:${row.projectFingerprint}/${row.slug}`);
  if (bySlug) return bySlug;
  return ftsSnippetByKey.get(`key:${row.key}`) ?? null;
}

function parseTimestampMs(raw: string | null | undefined): number {
  if (!raw) return 0;
  const parsed = Date.parse(raw);
  return Number.isNaN(parsed) ? 0 : parsed;
}

interface SessionListRowProps {
  row: UnifiedSessionRow;
  selected: boolean;
  locale: Locale;
  localDeviceLabel: string | null;
  ftsSnippet: string | null;
  sessionsTr: TranslationBundle["sessions"];
  onSelect: (key: string) => void;
}

const SessionListRow = React.memo(function SessionListRow({
  row,
  selected,
  locale,
  localDeviceLabel,
  ftsSnippet,
  sessionsTr,
  onSelect,
}: SessionListRowProps) {
  const isZh = locale === "zh-CN";
  const vis = getHarnessMeta(row.harness);
  const projectLabel = formatSessionProjectLabel(row.projectName);
  const projectTip = shortenHomePath(row.projectName);
  const hasRemote = row.isCrossDevice && Boolean(row.primaryRemoteDevice);
  const displayLocalDevice = !hasRemote ? (row.originDeviceId || localDeviceLabel) : null;
  const hasExtras =
    row.headCount > 1 ||
    row.dlpRedactionsCount > 0 ||
    row.hasUnhydratedMirror ||
    row.state !== "synced";
  const handleClick = useCallback(() => {
    onSelect(row.key);
  }, [onSelect, row.key]);

  return (
    <button
      type="button"
      role="option"
      aria-selected={selected}
      data-session-key={row.key}
      className={`session-row ${selected ? "selected" : ""}`}
      onClick={handleClick}
    >
      <div className="session-row-head">
        <div className="truncate sp-session-row-title">{row.title}</div>
        <span className="tabular sp-session-row-time">
          {formatRelativeTime(row.updatedAt, locale)}
        </span>
      </div>

      <div className="session-row-meta">
        <div className="sp-session-row-meta-left">
          <AgentIcon harness={row.harness} variant="bare" size={14} />
          <span className="sp-session-row-agent-name">{vis.displayName}</span>
          <span className="sp-meta-sep" aria-hidden="true">
            ·
          </span>
          <span
            className="truncate sp-session-row-project"
            title={projectTip !== projectLabel ? projectTip : undefined}
          >
            {projectLabel}
          </span>
          {hasRemote ? (
            <>
              <span className="sp-meta-sep" aria-hidden="true">
                ·
              </span>
              <span
                className="pill-remote-device"
                title={sessionsTr.remoteDevicesTooltip(row.remoteDeviceIds.join(", "))}
              >
                <span className="truncate">{formatRemoteDeviceLabel(row)}</span>
              </span>
            </>
          ) : displayLocalDevice ? (
            <>
              <span className="sp-meta-sep" aria-hidden="true">
                ·
              </span>
              <span className="truncate sp-session-row-local-device">{displayLocalDevice}</span>
            </>
          ) : null}
        </div>
        <span className="tabular sp-session-row-turns">
          {row.turnsCount} {isZh ? "轮" : "turns"}
        </span>
      </div>

      {hasExtras && (
        <div className="sp-session-row-extras">
          {row.headCount > 1 && (
            <span className="tabular">{sessionsTr.headsCountBadge(row.headCount)}</span>
          )}
          {row.dlpRedactionsCount > 0 && (
            <span className="sp-meta-amber tabular">
              {isZh
                ? `DLP 已脱敏 ${row.dlpRedactionsCount}`
                : `DLP redacted ${row.dlpRedactionsCount}`}
            </span>
          )}
          {row.hasUnhydratedMirror && (
            <span title={sessionsTr.headOnDemand}>{sessionsTr.cloudLazyBadge}</span>
          )}
          {row.state !== "synced" && (
            <span className={row.state === "modified" ? "sp-meta-amber" : undefined}>
              {row.state === "modified" ? sessionsTr.stateModified : sessionsTr.stateUntracked}
            </span>
          )}
        </div>
      )}

      {ftsSnippet && <div className="session-fts-snippet truncate">{ftsSnippet}</div>}
    </button>
  );
});

interface VirtualizedSessionListProps {
  rows: UnifiedSessionRow[];
  selectedKey: string | null;
  filterKey: string;
  hasAnyBadgeRow: boolean;
  hasSearchQuery: boolean;
  localDeviceLabel: string | null;
  ftsSnippetByKey: Map<string, string>;
  locale: Locale;
  sessionsTr: TranslationBundle["sessions"];
  scrollToSelectionSeq: number;
  onSelectSessionKey: (key: string | null) => void;
}

interface SessionWindowRange {
  startIndex: number;
  endIndex: number;
}

const VirtualizedSessionList = React.memo(function VirtualizedSessionList({
  rows,
  selectedKey,
  filterKey,
  hasAnyBadgeRow,
  hasSearchQuery,
  localDeviceLabel,
  ftsSnippetByKey,
  locale,
  sessionsTr,
  scrollToSelectionSeq,
  onSelectSessionKey,
}: VirtualizedSessionListProps) {
  const { rowHeight, rowPitch } = computeSessionRowGeometry({
    hasAnyBadgeRow,
    hasSearchQuery,
  });

  const listPaneRef = useRef<HTMLDivElement | null>(null);
  const scrollRafRef = useRef<number | null>(null);
  const lastUserClickedKeyRef = useRef<string | null>(null);
  const lastAutoScrolledKeyRef = useRef<string | null>(null);
  const lastScrollToSeqRef = useRef<number>(scrollToSelectionSeq);
  const prevFilterKeyRef = useRef<string | null>(null);

  const [viewportHeight, setViewportHeight] = useState(0);
  const viewportHeightRef = useRef(0);
  const rowsLengthRef = useRef(rows.length);
  const rowPitchRef = useRef(rowPitch);
  rowsLengthRef.current = rows.length;
  rowPitchRef.current = rowPitch;

  const [windowRange, setWindowRange] = useState<SessionWindowRange>(() => {
    const initial = computeVisibleWindow({
      totalCount: rows.length,
      scrollTop: 0,
      viewportHeight: 0,
      itemHeight: rowPitch,
      overscan: SESSION_LIST_OVERSCAN,
      fallbackCount: SESSION_LIST_INITIAL_FALLBACK_COUNT,
    });
    return { startIndex: initial.startIndex, endIndex: initial.endIndex };
  });
  const windowRangeRef = useRef<SessionWindowRange>(windowRange);

  const syncWindowFromDom = useCallback((scrollTopOverride?: number) => {
    const el = listPaneRef.current;
    const currentScrollTop =
      scrollTopOverride !== undefined ? scrollTopOverride : (el?.scrollTop ?? 0);
    const next = computeVisibleWindow({
      totalCount: rowsLengthRef.current,
      scrollTop: currentScrollTop,
      viewportHeight: viewportHeightRef.current,
      itemHeight: rowPitchRef.current,
      overscan: SESSION_LIST_OVERSCAN,
      fallbackCount: SESSION_LIST_INITIAL_FALLBACK_COUNT,
    });
    const prev = windowRangeRef.current;
    if (prev.startIndex !== next.startIndex || prev.endIndex !== next.endIndex) {
      const range = { startIndex: next.startIndex, endIndex: next.endIndex };
      windowRangeRef.current = range;
      setWindowRange((curr) =>
        curr.startIndex === range.startIndex && curr.endIndex === range.endIndex ? curr : range,
      );
    }
  }, []);

  // Track visible list pane height for virtual windowing
  useLayoutEffect(() => {
    const el = listPaneRef.current;
    if (!el) return;
    const measure = () => {
      const nextHeight = el.clientHeight;
      viewportHeightRef.current = nextHeight;
      setViewportHeight((prev) => (prev === nextHeight ? prev : nextHeight));
    };
    measure();
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(measure);
    observer.observe(el);
    return () => observer.disconnect();
  }, []);

  // Clean up any pending rAF scroll tick on unmount
  useEffect(() => {
    return () => {
      if (scrollRafRef.current !== null && typeof cancelAnimationFrame === "function") {
        cancelAnimationFrame(scrollRafRef.current);
      }
    };
  }, []);

  // Reset scrollTop to top whenever search/agent/device/state filters change
  useLayoutEffect(() => {
    if (prevFilterKeyRef.current === null) {
      prevFilterKeyRef.current = filterKey;
      return;
    }
    if (prevFilterKeyRef.current === filterKey) return;
    prevFilterKeyRef.current = filterKey;
    if (scrollRafRef.current !== null && typeof cancelAnimationFrame === "function") {
      cancelAnimationFrame(scrollRafRef.current);
      scrollRafRef.current = null;
    }
    if (listPaneRef.current) {
      listPaneRef.current.scrollTop = 0;
    }
    syncWindowFromDom(0);
  }, [filterKey, syncWindowFromDom]);

  // Recompute visible window immediately when list length, viewport height, or row pitch changes
  useLayoutEffect(() => {
    syncWindowFromDom();
  }, [rows.length, viewportHeight, rowPitch, syncWindowFromDom]);

  // Snap programmatically selected rows (e.g. jump from Overview/Popover/History or keyboard nav) into view synchronously
  useLayoutEffect(() => {
    const forceScroll = lastScrollToSeqRef.current !== scrollToSelectionSeq;
    lastScrollToSeqRef.current = scrollToSelectionSeq;
    if (!selectedKey || viewportHeight <= 0) return;
    if (!forceScroll && lastUserClickedKeyRef.current === selectedKey) {
      lastUserClickedKeyRef.current = null;
      return;
    }
    if (!forceScroll && lastAutoScrolledKeyRef.current === selectedKey) return;
    const el = listPaneRef.current;
    if (!el) return;
    const idx = rows.findIndex((r) => r.key === selectedKey);
    if (idx < 0) return;
    lastAutoScrolledKeyRef.current = selectedKey;
    const targetTop = computeScrollTopForIndex({
      index: idx,
      totalCount: rows.length,
      scrollTop: el.scrollTop,
      viewportHeight,
      itemHeight: rowPitch,
    });
    if (targetTop === null) return;
    if (scrollRafRef.current !== null && typeof cancelAnimationFrame === "function") {
      cancelAnimationFrame(scrollRafRef.current);
      scrollRafRef.current = null;
    }
    el.scrollTop = targetTop;
    syncWindowFromDom(el.scrollTop);
  }, [selectedKey, rows, viewportHeight, rowPitch, scrollToSelectionSeq, syncWindowFromDom]);

  const handleListScroll = useCallback(() => {
    const el = listPaneRef.current;
    if (el && rowsLengthRef.current > 0 && viewportHeightRef.current > 0) {
      const pitch = rowPitchRef.current;
      const range = windowRangeRef.current;
      const renderedTop = range.startIndex * pitch;
      const renderedBottom = range.endIndex * pitch;
      const viewTop = el.scrollTop;
      const viewBottom = viewTop + viewportHeightRef.current;
      const clippedTop = range.startIndex > 0 && viewTop < renderedTop;
      const clippedBottom = range.endIndex < rowsLengthRef.current && viewBottom > renderedBottom;
      if (clippedTop || clippedBottom) {
        if (scrollRafRef.current !== null && typeof cancelAnimationFrame === "function") {
          cancelAnimationFrame(scrollRafRef.current);
          scrollRafRef.current = null;
        }
        syncWindowFromDom(viewTop);
        return;
      }
    }
    if (scrollRafRef.current !== null) return;
    const flush = () => {
      scrollRafRef.current = null;
      syncWindowFromDom();
    };
    if (typeof requestAnimationFrame === "function") {
      scrollRafRef.current = requestAnimationFrame(flush);
    } else {
      flush();
    }
  }, [syncWindowFromDom]);

  const handleSelectRow = useCallback(
    (key: string) => {
      lastUserClickedKeyRef.current = key;
      lastAutoScrolledKeyRef.current = key;
      onSelectSessionKey(key);
    },
    [onSelectSessionKey],
  );

  const handleListKeyDown = useCallback(
    (e: React.KeyboardEvent<HTMLDivElement>) => {
      if (rows.length === 0) return;
      if (
        e.key !== "ArrowDown" &&
        e.key !== "ArrowUp" &&
        e.key !== "Home" &&
        e.key !== "End"
      ) {
        return;
      }
      e.preventDefault();
      const currentIdx = selectedKey ? rows.findIndex((r) => r.key === selectedKey) : -1;
      let nextIdx = 0;
      if (e.key === "ArrowDown") {
        nextIdx = currentIdx < 0 ? 0 : Math.min(rows.length - 1, currentIdx + 1);
      } else if (e.key === "ArrowUp") {
        nextIdx = currentIdx < 0 ? 0 : Math.max(0, currentIdx - 1);
      } else if (e.key === "End") {
        nextIdx = rows.length - 1;
      }
      const nextRow = rows[nextIdx];
      if (!nextRow) return;
      lastUserClickedKeyRef.current = null;
      lastAutoScrolledKeyRef.current = null;
      onSelectSessionKey(nextRow.key);
    },
    [rows, selectedKey, onSelectSessionKey],
  );

  const effectiveRange = useMemo<SessionWindowRange>(() => {
    if (rows.length === 0) {
      return { startIndex: 0, endIndex: 0 };
    }
    if (
      windowRange.startIndex >= rows.length ||
      windowRange.endIndex <= windowRange.startIndex
    ) {
      const fallback = computeVisibleWindow({
        totalCount: rows.length,
        scrollTop: listPaneRef.current?.scrollTop ?? 0,
        viewportHeight,
        itemHeight: rowPitch,
        overscan: SESSION_LIST_OVERSCAN,
        fallbackCount: SESSION_LIST_INITIAL_FALLBACK_COUNT,
      });
      return { startIndex: fallback.startIndex, endIndex: fallback.endIndex };
    }
    return {
      startIndex: windowRange.startIndex,
      endIndex: Math.min(rows.length, windowRange.endIndex),
    };
  }, [rows.length, windowRange.startIndex, windowRange.endIndex, viewportHeight, rowPitch]);

  const canvasHeight = Math.max(0, rows.length * rowPitch - SESSION_ROW_GAP);

  const visibleItems: React.ReactNode[] = [];
  for (let i = effectiveRange.startIndex; i < effectiveRange.endIndex; i += 1) {
    const row = rows[i];
    const ftsSnippet = hasSearchQuery ? lookupFtsSnippet(row, ftsSnippetByKey) : null;
    visibleItems.push(
      <div
        key={row.key}
        className="sessions-list-item"
        style={{
          height: rowHeight,
          transform: `translate3d(0, ${i * rowPitch}px, 0)`,
        }}
      >
        <SessionListRow
          row={row}
          selected={selectedKey === row.key}
          locale={locale}
          localDeviceLabel={localDeviceLabel}
          ftsSnippet={ftsSnippet}
          sessionsTr={sessionsTr}
          onSelect={handleSelectRow}
        />
      </div>,
    );
  }

  return (
    <div
      ref={listPaneRef}
      className="sessions-list-pane"
      role="listbox"
      tabIndex={0}
      aria-label={sessionsTr.title}
      onScroll={handleListScroll}
      onKeyDown={handleListKeyDown}
    >
      {rows.length === 0 ? (
        <div className="empty-state">
          <div className="empty-state-title">{sessionsTr.emptyTitle}</div>
          <div className="empty-state-desc">{sessionsTr.emptyDesc}</div>
        </div>
      ) : (
        <div className="sessions-list-canvas" style={{ height: canvasHeight }}>
          {visibleItems}
        </div>
      )}
    </div>
  );
});

interface ProjectSessionGroup {
  fingerprint: string;
  name: string;
  rows: UnifiedSessionRow[];
  latestUpdatedAt: string;
}

interface GroupedSessionListProps {
  rows: UnifiedSessionRow[];
  selectedKey: string | null;
  hasSearchQuery: boolean;
  localDeviceLabel: string | null;
  ftsSnippetByKey: Map<string, string>;
  locale: Locale;
  sessionsTr: TranslationBundle["sessions"];
  onSelectSessionKey: (key: string | null) => void;
}

const GroupedSessionList = React.memo(function GroupedSessionList({
  rows,
  selectedKey,
  hasSearchQuery,
  localDeviceLabel,
  ftsSnippetByKey,
  locale,
  sessionsTr,
  onSelectSessionKey,
}: GroupedSessionListProps) {
  const [collapsed, setCollapsed] = useState<Record<string, boolean>>({});

  const groups = useMemo<ProjectSessionGroup[]>(() => {
    const map = new Map<string, ProjectSessionGroup>();
    for (const row of rows) {
      const fp = row.projectFingerprint || "_global";
      const existing = map.get(fp);
      if (existing) {
        existing.rows.push(row);
        if (row.updatedAt > existing.latestUpdatedAt) {
          existing.latestUpdatedAt = row.updatedAt;
        }
      } else {
        map.set(fp, {
          fingerprint: fp,
          name: row.projectName || fp,
          rows: [row],
          latestUpdatedAt: row.updatedAt,
        });
      }
    }
    return Array.from(map.values()).sort((a, b) => {
      const aGlobal = a.fingerprint === "_global";
      const bGlobal = b.fingerprint === "_global";
      if (aGlobal !== bGlobal) return aGlobal ? 1 : -1;
      if (b.latestUpdatedAt !== a.latestUpdatedAt) {
        return b.latestUpdatedAt.localeCompare(a.latestUpdatedAt);
      }
      return a.name.localeCompare(b.name);
    });
  }, [rows]);

  const toggleGroup = useCallback((fp: string) => {
    setCollapsed((prev) => ({ ...prev, [fp]: !prev[fp] }));
  }, []);

  return (
    <div
      className="sessions-list-pane sessions-grouped-pane"
      role="listbox"
      tabIndex={0}
      aria-label={sessionsTr.title}
    >
      {rows.length === 0 ? (
        <div className="empty-state">
          <div className="empty-state-title">{sessionsTr.emptyTitle}</div>
          <div className="empty-state-desc">{sessionsTr.emptyDesc}</div>
        </div>
      ) : (
        <div className="sp-project-groups">
          {groups.map((group) => {
            const isCollapsed = Boolean(collapsed[group.fingerprint]);
            const label = formatSessionProjectLabel(group.name);
            const tip = shortenHomePath(group.name);
            return (
              <div key={group.fingerprint} className="sp-project-group">
                <button
                  type="button"
                  className="sp-project-group-header"
                  aria-expanded={!isCollapsed}
                  title={tip !== label ? tip : undefined}
                  onClick={() => toggleGroup(group.fingerprint)}
                >
                  <span className="sp-project-group-chevron" aria-hidden="true">
                    {isCollapsed ? <IconChevronRight size={12} /> : <IconChevronDown size={12} />}
                  </span>
                  <IconFolder size={13} />
                  <span className="truncate sp-project-group-title">{label}</span>
                  <span className="tabular sp-project-group-count">{group.rows.length}</span>
                </button>
                {!isCollapsed && (
                  <div className="sp-project-group-rows">
                    {group.rows.map((row) => {
                      const ftsSnippet = hasSearchQuery
                        ? lookupFtsSnippet(row, ftsSnippetByKey)
                        : null;
                      return (
                        <div key={row.key} className="sp-project-group-row">
                          <SessionListRow
                            row={row}
                            selected={selectedKey === row.key}
                            locale={locale}
                            localDeviceLabel={localDeviceLabel}
                            ftsSnippet={ftsSnippet}
                            sessionsTr={sessionsTr}
                            onSelect={onSelectSessionKey}
                          />
                        </div>
                      );
                    })}
                  </div>
                )}
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
});

export function buildUnifiedSessions(
  data: ListSessionsResult | null,
  localDeviceId?: string | null,
  localDeviceName?: string | null,
): UnifiedSessionRow[] {
  if (!data) return [];
  const localDeviceSet = buildLocalDeviceSet(localDeviceId, localDeviceName);
  const liveBySlug = new Map<string, LiveSyncState>();
  const liveByConvId = new Map<string, LiveSyncState>();

  for (const live of data.liveSessions) {
    if (live.trackedSlug) {
      liveBySlug.set(`${live.projectFingerprint}/${live.trackedSlug}`, live.syncState);
    }
    if (live.summary.conversationId) {
      liveByConvId.set(
        `${live.summary.harness}:${live.summary.conversationId}`,
        live.syncState,
      );
    }
  }

  const seenKeys = new Set<string>();
  const allocateUniqueKey = (baseKey: string): string => {
    if (!seenKeys.has(baseKey)) {
      seenKeys.add(baseKey);
      return baseKey;
    }
    let suffix = 2;
    while (seenKeys.has(`${baseKey}#${suffix}`)) {
      suffix += 1;
    }
    const uniqueKey = `${baseKey}#${suffix}`;
    seenKeys.add(uniqueKey);
    return uniqueKey;
  };

  const rows: UnifiedSessionRow[] = data.sessions.map((s) => {
    const slugKey = `${s.projectFingerprint}/${s.meta.slug}`;
    const sessionId = s.sessionId || s.meta.id;
    const key = allocateUniqueKey(sessionId ? `session:${sessionId}` : slugKey);
    const convKey = s.meta.sourceConversationId
      ? `${s.meta.sourceHarness}:${s.meta.sourceConversationId}`
      : "";
    const liveState =
      liveBySlug.get(slugKey) ?? (convKey ? liveByConvId.get(convKey) : undefined) ?? "synced";
    const updatedAt = s.lastTurnAt || s.meta.updatedAt;
    const origin = resolveSessionDeviceOrigin(s, localDeviceSet);
    return {
      key,
      sessionId,
      projectFingerprint: s.projectFingerprint,
      projectName: s.projectName || s.projectFingerprint,
      slug: s.meta.slug,
      title: s.meta.title || s.meta.slug,
      harness: s.meta.sourceHarness,
      state: liveState,
      turnsCount: s.turnCount,
      mergesCount: s.mergeCount,
      headCount: countSessionHeads(s),
      heads: s.heads ?? [],
      dlpRedactionsCount: s.dlpRedactionsCount ?? 0,
      hasUnhydratedMirror: hasUnhydratedHeads(s),
      updatedAt,
      updatedAtMs: parseTimestampMs(updatedAt),
      conversationId: s.meta.sourceConversationId,
      isUntrackedLive: false,
      originDeviceId: origin.originDeviceId,
      isFromRemoteOrigin: origin.isFromRemoteOrigin,
      isCrossDevice: origin.isCrossDevice,
      remoteDeviceIds: origin.remoteDeviceIds,
      primaryRemoteDevice: origin.primaryRemoteDevice,
    };
  });

  for (const untracked of data.untrackedLiveSessions) {
    const slug = `${untracked.summary.harness}-${untracked.summary.conversationId.slice(0, 8)}`;
    const updatedAt = untracked.summary.updatedAt;
    const key = allocateUniqueKey(
      `live:${untracked.projectFingerprint}/${untracked.summary.conversationId}`,
    );
    rows.push({
      key,
      projectFingerprint: untracked.projectFingerprint,
      projectName: untracked.projectName || untracked.projectFingerprint,
      slug,
      title: untracked.summary.title || slug,
      harness: untracked.summary.harness,
      state: "untracked",
      turnsCount: untracked.summary.stepCount ?? 0,
      mergesCount: 0,
      headCount: 1,
      heads: [],
      dlpRedactionsCount: 0,
      hasUnhydratedMirror: false,
      updatedAt,
      updatedAtMs: parseTimestampMs(updatedAt),
      conversationId: untracked.summary.conversationId,
      isUntrackedLive: true,
      originDeviceId: localDeviceId ?? null,
      isFromRemoteOrigin: false,
      isCrossDevice: false,
      remoteDeviceIds: [],
      primaryRemoteDevice: null,
    });
  }

  rows.sort((a, b) => b.updatedAtMs - a.updatedAtMs);
  return rows;
}

export function SessionsView({
  sessionsData,
  harnesses,
  selectedAgent,
  selectedSessionKey,
  localDeviceId = null,
  localDeviceName = null,
  deviceFilter: controlledDeviceFilter,
  locale,
  tr,
  onSelectAgent,
  onSelectDeviceFilter,
  onSelectSessionKey,
  onJumpToCommit,
  onSnapshotSession,
  onCopyText,
  onNotify,
  refreshToken,
}: SessionsViewProps) {
  const isZh = locale === "zh-CN";
  const [search, setSearch] = useState("");
  const [ftsResult, setFtsResult] = useState<SearchSessionsResult | null>(null);
  const [ftsSearching, setFtsSearching] = useState(false);
  const [stateFilter, setStateFilter] = useState<"all" | LiveSyncState>("all");
  const [projectFilter, setProjectFilter] = useState<string>("all");
  const [groupByProject, setGroupByProject] = useState<boolean>(() => {
    try {
      return window.localStorage.getItem("huma.sessions.groupByProject") === "1";
    } catch {
      return false;
    }
  });
  const toggleGroupByProject = useCallback(() => {
    setGroupByProject((prev) => {
      const next = !prev;
      try {
        window.localStorage.setItem("huma.sessions.groupByProject", next ? "1" : "0");
      } catch {
        // Ignore storage quota/sandbox errors
      }
      return next;
    });
  }, []);
  const [internalDeviceFilter, setInternalDeviceFilter] = useState<SessionDeviceFilter>("all");
  const [scrollToSelectionSeq, setScrollToSelectionSeq] = useState(0);
  const searchInputRef = useRef<HTMLInputElement | null>(null);
  const activeDeviceFilter = controlledDeviceFilter ?? internalDeviceFilter;
  const setActiveDeviceFilter = useCallback(
    (next: SessionDeviceFilter) => {
      if (onSelectDeviceFilter) {
        onSelectDeviceFilter(next);
      } else {
        setInternalDeviceFilter(next);
      }
    },
    [onSelectDeviceFilter],
  );
  const [detailTab, setDetailTab] = useState<DetailTab>("overview");
  const detailTabsSectionRef = useRef<HTMLDivElement | null>(null);
  const [restoreMode, setRestoreMode] = useState<RestoreMode>("native");
  const [crossTarget, setCrossTarget] = useState<HarnessType>("claude-code");
  const [detail, setDetail] = useState<SessionDetail | null>(null);
  const [selectedHeadId, setSelectedHeadId] = useState<string | null>(null);
  const [dlpEvents, setDlpEvents] = useState<DlpAuditEvent[]>([]);
  const [dlpExpanded, setDlpExpanded] = useState(false);
  const [loadingDetail, setLoadingDetail] = useState(false);
  const [hydratingHeadId, setHydratingHeadId] = useState<string | null>(null);
  const [snapshotting, setSnapshotting] = useState(false);
  const [restoring, setRestoring] = useState(false);
  const [exportingGit, setExportingGit] = useState(false);
  const [restoreResult, setRestoreResult] = useState<CheckoutResult | null>(null);
  const [detailReloadSeq, setDetailReloadSeq] = useState(0);

  // Explicit Synthesize modal state
  const [synthOpen, setSynthOpen] = useState(false);
  const [synthHeadIds, setSynthHeadIds] = useState<string[]>([]);
  const [synthTargetHarness, setSynthTargetHarness] = useState<HarnessType>("antigravity");
  const [synthSummary, setSynthSummary] = useState("");
  const [synthesizing, setSynthesizing] = useState(false);

  const searchSeqRef = useRef(0);

  const allRows = useMemo(
    () => buildUnifiedSessions(sessionsData, localDeviceId, localDeviceName),
    [sessionsData, localDeviceId, localDeviceName],
  );

  const localDeviceLabel = useMemo(() => {
    const label = (localDeviceName || localDeviceId || "").trim();
    return label || null;
  }, [localDeviceName, localDeviceId]);

  const { agentScopedTotal, remoteCount, localCount } = useMemo(() => {
    let total = 0;
    let remote = 0;
    let local = 0;
    for (const row of allRows) {
      if (selectedAgent !== "all" && row.harness !== selectedAgent) continue;
      total += 1;
      if (matchesSessionDeviceFilter(row, "remote")) remote += 1;
      if (matchesSessionDeviceFilter(row, "local")) local += 1;
    }
    return { agentScopedTotal: total, remoteCount: remote, localCount: local };
  }, [allRows, selectedAgent]);

  const countsByAgent = useMemo(() => {
    const map: Record<string, number> = {};
    for (const row of allRows) {
      map[row.harness] = (map[row.harness] ?? 0) + 1;
    }
    return map;
  }, [allRows]);

  const visibleHarnesses = useMemo(
    () => filterDetectedAgents(harnesses, countsByAgent),
    [harnesses, countsByAgent],
  );

  const projectOptions = useMemo(() => {
    const map = new Map<
      string,
      { fingerprint: string; name: string; count: number; latestUpdatedAt: string }
    >();
    for (const row of allRows) {
      if (selectedAgent !== "all" && row.harness !== selectedAgent) continue;
      if (!matchesSessionDeviceFilter(row, activeDeviceFilter)) continue;
      if (stateFilter !== "all" && row.state !== stateFilter) continue;
      const fp = row.projectFingerprint || "_global";
      const existing = map.get(fp);
      if (existing) {
        existing.count += 1;
        if (row.updatedAt > existing.latestUpdatedAt) {
          existing.latestUpdatedAt = row.updatedAt;
        }
      } else {
        map.set(fp, {
          fingerprint: fp,
          name: formatSessionProjectLabel(row.projectName || fp),
          count: 1,
          latestUpdatedAt: row.updatedAt,
        });
      }
    }
    return Array.from(map.values()).sort((a, b) => {
      const aGlobal = a.fingerprint === "_global";
      const bGlobal = b.fingerprint === "_global";
      if (aGlobal !== bGlobal) return aGlobal ? 1 : -1;
      if (b.count !== a.count) return b.count - a.count;
      if (b.latestUpdatedAt !== a.latestUpdatedAt) {
        return b.latestUpdatedAt.localeCompare(a.latestUpdatedAt);
      }
      return a.name.localeCompare(b.name);
    });
  }, [allRows, selectedAgent, activeDeviceFilter, stateFilter]);

  useEffect(() => {
    if (
      projectFilter !== "all" &&
      !projectOptions.some((opt) => opt.fingerprint === projectFilter)
    ) {
      setProjectFilter("all");
    }
  }, [projectFilter, projectOptions]);

  const crossImportTargets = useMemo<HarnessType[]>(() => {
    const seen = new Set<HarnessType>();
    const ordered: HarnessType[] = [];
    for (const h of harnesses) {
      if (h.detected && h.harness !== "manual" && !seen.has(h.harness)) {
        seen.add(h.harness);
        ordered.push(h.harness);
      }
    }
    for (const h of POPULAR_CROSS_IMPORT_TARGETS) {
      if (!seen.has(h)) {
        seen.add(h);
        ordered.push(h);
      }
    }
    return ordered;
  }, [harnesses]);

  // Debounced instant FTS5 full-text search
  useEffect(() => {
    const trimmed = search.trim();
    if (!trimmed) {
      setFtsResult(null);
      setFtsSearching(false);
      return;
    }
    const seq = ++searchSeqRef.current;
    setFtsSearching(true);
    const timer = setTimeout(() => {
      void humaApi
        .searchSessions({
          query: trimmed,
          harness: selectedAgent === "all" ? undefined : selectedAgent,
          limit: 40,
        })
        .then((res) => {
          if (searchSeqRef.current === seq) {
            setFtsResult(res);
          }
        })
        .catch(() => {
          if (searchSeqRef.current === seq) {
            setFtsResult(null);
          }
        })
        .finally(() => {
          if (searchSeqRef.current === seq) {
            setFtsSearching(false);
          }
        });
    }, 160);

    return () => clearTimeout(timer);
  }, [search, selectedAgent]);

  // Build quick FTS5 snippet lookup by sessionId or project/slug
  const ftsSnippetByKey = useMemo(() => {
    const map = new Map<string, string>();
    if (!ftsResult || !search.trim()) return map;
    for (const hit of ftsResult.sessionHits) {
      if (hit.sessionId) map.set(`id:${hit.sessionId}`, hit.snippet);
      if (hit.projectFingerprint && hit.displaySlug) {
        map.set(`key:${hit.projectFingerprint}/${hit.displaySlug}`, hit.snippet);
      }
    }
    for (const th of ftsResult.turnHits) {
      if (th.sessionId && !map.has(`id:${th.sessionId}`)) {
        map.set(`id:${th.sessionId}`, th.snippet);
      }
    }
    return map;
  }, [ftsResult, search]);

  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase();
    return allRows.filter((row) => {
      if (selectedAgent !== "all" && row.harness !== selectedAgent) return false;
      if (!matchesSessionDeviceFilter(row, activeDeviceFilter)) return false;
      if (stateFilter !== "all" && row.state !== stateFilter) return false;
      if (projectFilter !== "all" && row.projectFingerprint !== projectFilter) return false;
      if (q) {
        const localMatch =
          row.title.toLowerCase().includes(q) ||
          row.projectName.toLowerCase().includes(q) ||
          row.slug.toLowerCase().includes(q) ||
          (row.originDeviceId?.toLowerCase().includes(q) ?? false) ||
          row.remoteDeviceIds.some((dev) => dev.toLowerCase().includes(q));
        const ftsMatch = lookupFtsSnippet(row, ftsSnippetByKey) !== null;
        if (!localMatch && !ftsMatch) {
          return false;
        }
      }
      return true;
    });
  }, [
    allRows,
    selectedAgent,
    activeDeviceFilter,
    stateFilter,
    projectFilter,
    search,
    ftsSnippetByKey,
  ]);

  const currentRow = useMemo(() => {
    if (filtered.length === 0) return null;
    if (selectedSessionKey) {
      const exact =
        filtered.find((r) => r.key === selectedSessionKey) ??
        filtered.find(
          (r) =>
            (r.sessionId && r.sessionId === selectedSessionKey) ||
            `${r.projectFingerprint}/${r.slug}` === selectedSessionKey ||
            r.slug === selectedSessionKey,
        );
      if (exact) return exact;
    }
    return filtered[0];
  }, [filtered, selectedSessionKey]);

  useEffect(() => {
    if (currentRow && currentRow.key !== selectedSessionKey) {
      onSelectSessionKey(currentRow.key);
    }
  }, [currentRow, selectedSessionKey, onSelectSessionKey]);

  const filterKey = `${search}\0${selectedAgent}\0${activeDeviceFilter}\0${stateFilter}\0${projectFilter}\0${groupByProject ? "g" : "f"}`;
  const hasSearchQuery = search.trim().length > 0;
  const hasAnyBadgeRow = useMemo(() => filtered.some(hasRowExtraBadges), [filtered]);

  // Reset per-session head selection & DLP disclosure when switching sessions
  useEffect(() => {
    setSelectedHeadId(null);
    setDlpExpanded(false);
    setRestoreResult(null);
  }, [currentRow?.key]);

  useEffect(() => {
    if (!currentRow || currentRow.isUntrackedLive) {
      setDetail(null);
      setDlpEvents([]);
      return;
    }
    let cancelled = false;
    setLoadingDetail(true);
    humaApi
      .getSessionDetail({
        projectFingerprint: currentRow.projectFingerprint,
        sessionSlug: currentRow.slug,
        sessionId: currentRow.sessionId,
        headId: selectedHeadId ?? undefined,
      })
      .then((res) => {
        if (cancelled) return;
        setDetail(res);
        if (res.dlpAuditEvents && res.dlpAuditEvents.length > 0) {
          setDlpEvents(res.dlpAuditEvents);
        } else if (res.sessionId || currentRow.sessionId) {
          void humaApi
            .getDlpAudit({ sessionId: res.sessionId ?? currentRow.sessionId, limit: 50 })
            .then((evts) => {
              if (!cancelled) setDlpEvents(evts);
            })
            .catch(() => {
              if (!cancelled) setDlpEvents([]);
            });
        } else {
          setDlpEvents([]);
        }
      })
      .catch((err) => {
        if (!cancelled) {
          setDetail(null);
          setDlpEvents([]);
          onNotify(formatIpcError(err), "error");
        }
      })
      .finally(() => {
        if (!cancelled) setLoadingDetail(false);
      });
    return () => {
      cancelled = true;
    };
  }, [currentRow?.key, selectedHeadId, refreshToken, detailReloadSeq]);

  const headTreeNodes = useMemo(() => {
    const heads = detail?.heads ?? currentRow?.heads ?? [];
    return flattenSessionHeadTree(buildSessionHeadTree(heads));
  }, [detail?.heads, currentRow?.heads]);

  const activeHead = useMemo(
    () => resolveActiveHead(detail, selectedHeadId) ?? headTreeNodes[0]?.head ?? null,
    [detail, selectedHeadId, headTreeNodes],
  );

  const timelineEntries = useMemo(() => {
    if (!detail) return [];
    const seen = new Set<string>();
    const items: Array<{
      id: string;
      shortSha: string;
      sha: string;
      isMerge: boolean;
      branch: string;
      time: string;
      device: string;
      subject: string;
      turnsDelta?: string;
      strategy: string;
    }> = [];

    for (const c of detail.commits ?? []) {
      const key = c.shortSha || c.sha;
      seen.add(key);
      items.push(
        normalizeSessionTimelineCommit(c, {
          conflictResolved: tr.sessions.conflictResolved,
          snapshotBadge: tr.sessions.snapshotBadge,
        }),
      );
    }

    for (const m of detail.merges ?? []) {
      const shaRef = m.oursCommit || m.theirsCommit || m.id;
      const short = shaRef.slice(0, 7);
      if (
        seen.has(short) ||
        items.some((it) => it.isMerge && it.branch === m.theirsBranch && it.time === m.mergedAt)
      ) {
        continue;
      }
      items.push({
        id: `m-${m.id}`,
        shortSha: short,
        sha: shaRef,
        isMerge: true,
        branch: m.theirsBranch,
        time: m.mergedAt,
        device: m.oursBranch,
        subject: `Auto-merge ${m.theirsBranch} → ${m.oursBranch}`,
        strategy: m.summary || tr.sessions.conflictResolved,
      });
    }

    items.sort((a, b) => Date.parse(b.time || "0") - Date.parse(a.time || "0"));
    return items;
  }, [detail, tr]);

  const handleHydrateHead = useCallback(
    async (head: SessionHeadSummary) => {
      const sid = detail?.sessionId ?? currentRow?.sessionId ?? head.sessionId;
      if (!sid || hydratingHeadId) return;
      setHydratingHeadId(head.headId);
      try {
        const res = await humaApi.hydrateHead({ sessionId: sid, headId: head.headId });
        onNotify(
          tr.sessions.hydratedToast(res.chunksDownloaded, formatBytes(res.bytesDownloaded)),
          "success",
        );
        setDetailReloadSeq((n) => n + 1);
      } catch (err) {
        onNotify(formatIpcError(err), "error");
      } finally {
        setHydratingHeadId(null);
      }
    },
    [detail?.sessionId, currentRow?.sessionId, hydratingHeadId, onNotify, tr],
  );

  const openSynthesizeModal = () => {
    const heads = detail?.heads ?? currentRow?.heads ?? [];
    const activeIds = heads.filter((h) => h.status === "active").map((h) => h.headId);
    const initialSelection =
      activeIds.length >= 2 ? activeIds : heads.slice(0, 2).map((h) => h.headId);
    setSynthHeadIds(initialSelection);
    setSynthTargetHarness(activeHead?.harness ?? currentRow?.harness ?? "antigravity");
    setSynthSummary("");
    setSynthOpen(true);
  };

  const handleConfirmSynthesize = async () => {
    const sid = detail?.sessionId ?? currentRow?.sessionId;
    if (!sid || synthHeadIds.length < 2 || synthesizing) return;
    setSynthesizing(true);
    try {
      const res = await humaApi.synthesizeHeads({
        sessionId: sid,
        sourceHeadIds: synthHeadIds,
        summary: synthSummary.trim() || undefined,
        targetHarness: synthTargetHarness,
      });
      setSynthOpen(false);
      setSelectedHeadId(res.newHeadId);
      setDetailReloadSeq((n) => n + 1);
      onNotify(tr.sessions.synthesizedToast(res.newHeadId), "success");
    } catch (err) {
      onNotify(formatIpcError(err), "error");
    } finally {
      setSynthesizing(false);
    }
  };

  const handleRestore = async (row: UnifiedSessionRow) => {
    setRestoring(true);
    try {
      const res = await humaApi.checkoutSession({
        target: row.slug,
        projectFingerprint: row.projectFingerprint,
        sessionSlug: row.slug,
        sessionId: detail?.sessionId ?? row.sessionId,
        headId: activeHead?.headId ?? undefined,
        targetConversationId: activeHead?.sourceConversationId ?? row.conversationId ?? undefined,
        mode: restoreMode === "handoff" ? "handoff" : restoreMode === "native" ? "native" : "auto",
        to:
          restoreMode === "cross"
            ? crossTarget
            : restoreMode === "handoff"
              ? "handoff"
              : activeHead?.harness ?? row.harness,
      });
      setRestoreResult(res);
      onNotify(`${tr.sessions.restoreSuccess}: ${row.slug}`, "success");
    } catch (err) {
      onNotify(formatIpcError(err), "error");
    } finally {
      setRestoring(false);
    }
  };

  const handleSnapshot = async (row: UnifiedSessionRow) => {
    setSnapshotting(true);
    try {
      await onSnapshotSession(row);
    } finally {
      setSnapshotting(false);
    }
  };

  const handleExportSessionGitLayout = async (row: UnifiedSessionRow) => {
    if (exportingGit) return;
    setExportingGit(true);
    try {
      const picked = await humaApi.pickDirectory({ title: tr.migration.gitExportTitle });
      if (!picked.path) return;
      const res = await humaApi.exportGitLayout({
        outDir: picked.path,
        projectFingerprint: row.projectFingerprint,
        sessionId: detail?.sessionId ?? row.sessionId,
      });
      onNotify(
        tr.migration.gitExportSuccess(res.sessionsExported, res.turnsExported, res.outDir),
        "success",
      );
    } catch (err) {
      onNotify(formatIpcError(err), "error");
    } finally {
      setExportingGit(false);
    }
  };

  const activeHeadLabel = activeHead
    ? formatHeadLabel(activeHead, getHarnessMeta(activeHead.harness).displayName)
    : null;

  const allRowsRef = useRef(allRows);
  const filteredRef = useRef(filtered);
  allRowsRef.current = allRows;
  filteredRef.current = filtered;

  // Global keyboard shortcut bridge: ⌘K / huma:focus-search & Overview Jump Back In / huma:open-session
  useEffect(() => {
    const onFocusSearch = () => {
      const input = searchInputRef.current;
      if (input) {
        input.focus();
        input.select();
      }
    };

    const onOpenSession = (evt: Event) => {
      const detailPayload = (
        evt as CustomEvent<{
          session?:
            | (Partial<UnifiedSessionRow> & { meta?: { id?: string; slug?: string } })
            | string;
          key?: string;
          sessionId?: string;
          projectFingerprint?: string;
          slug?: string;
        }>
      ).detail;
      if (!detailPayload) return;

      const rawSession = detailPayload.session;
      const targetKey =
        typeof rawSession === "string"
          ? rawSession
          : rawSession?.key ?? detailPayload.key ?? null;
      const targetSessionId =
        typeof rawSession === "object"
          ? rawSession?.sessionId ?? rawSession?.meta?.id ?? detailPayload.sessionId ?? null
          : detailPayload.sessionId ?? null;
      const targetProject =
        typeof rawSession === "object"
          ? rawSession?.projectFingerprint ?? detailPayload.projectFingerprint ?? null
          : detailPayload.projectFingerprint ?? null;
      const targetSlug =
        typeof rawSession === "object"
          ? rawSession?.slug ?? rawSession?.meta?.slug ?? detailPayload.slug ?? null
          : detailPayload.slug ?? null;

      const rows = allRowsRef.current;
      const matched =
        (targetKey ? rows.find((r) => r.key === targetKey) : undefined) ??
        (targetSessionId ? rows.find((r) => r.sessionId === targetSessionId) : undefined) ??
        (targetProject && targetSlug
          ? rows.find((r) => r.projectFingerprint === targetProject && r.slug === targetSlug)
          : undefined) ??
        (targetSlug ? rows.find((r) => r.slug === targetSlug) : undefined) ??
        (targetKey
          ? rows.find(
              (r) =>
                (r.sessionId && r.sessionId === targetKey) ||
                `${r.projectFingerprint}/${r.slug}` === targetKey ||
                r.slug === targetKey,
            )
          : undefined);

      if (!matched) {
        if (targetKey) {
          onSelectSessionKey(targetKey);
          setScrollToSelectionSeq((n) => n + 1);
        }
        return;
      }

      // If current filters hide the target session, relax them so Jump Back In always lands cleanly
      if (!filteredRef.current.some((r) => r.key === matched.key)) {
        setSearch("");
        setStateFilter("all");
        onSelectAgent("all");
        setActiveDeviceFilter("all");
      }
      onSelectSessionKey(matched.key);
      setScrollToSelectionSeq((n) => n + 1);
    };

    window.addEventListener("huma:focus-search", onFocusSearch);
    window.addEventListener("huma:open-session", onOpenSession);
    return () => {
      window.removeEventListener("huma:focus-search", onFocusSearch);
      window.removeEventListener("huma:open-session", onOpenSession);
    };
  }, [onSelectAgent, onSelectSessionKey, setActiveDeviceFilter]);

  // Escape key closes the Synthesize modal safely
  useEffect(() => {
    if (!synthOpen) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape" && !synthesizing) {
        e.preventDefault();
        setSynthOpen(false);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [synthOpen, synthesizing]);

  const handleSearchKeyDown = useCallback(
    (e: React.KeyboardEvent<HTMLInputElement>) => {
      if (e.key === "Escape" && search.length > 0) {
        e.preventDefault();
        setSearch("");
        return;
      }
      if ((e.key === "ArrowDown" || e.key === "ArrowUp") && filtered.length > 0) {
        e.preventDefault();
        const curIdx = currentRow ? filtered.findIndex((r) => r.key === currentRow.key) : -1;
        const nextIdx =
          e.key === "ArrowDown"
            ? curIdx < 0
              ? 0
              : Math.min(filtered.length - 1, curIdx + 1)
            : curIdx < 0
              ? 0
              : Math.max(0, curIdx - 1);
        const next = filtered[nextIdx];
        if (next) {
          onSelectSessionKey(next.key);
          setScrollToSelectionSeq((n) => n + 1);
        }
      }
    },
    [search, filtered, currentRow, onSelectSessionKey],
  );

  const searchPlaceholder = useMemo(() => {
    if (allRows.length > 0) {
      return isZh
        ? `搜索 ${allRows.length} 条会话标题、项目或内容…`
        : `Search ${allRows.length} sessions by title, project, or content…`;
    }
    return tr.sessions.searchPlaceholder;
  }, [allRows.length, isZh, tr.sessions.searchPlaceholder]);

  const handleDetailTabKeyDown = useCallback(
    (e: React.KeyboardEvent<HTMLDivElement>) => {
      const order: DetailTab[] = ["overview", "restore", "merges"];
      const idx = order.indexOf(detailTab);
      if (e.key === "ArrowRight") {
        e.preventDefault();
        setDetailTab(order[(idx + 1) % order.length]);
      } else if (e.key === "ArrowLeft") {
        e.preventDefault();
        setDetailTab(order[(idx - 1 + order.length) % order.length]);
      } else if (e.key === "Home") {
        e.preventDefault();
        setDetailTab(order[0]);
      } else if (e.key === "End") {
        e.preventDefault();
        setDetailTab(order[order.length - 1]);
      }
    },
    [detailTab],
  );

  const detailDeviceLabel = useMemo(() => {
    if (!currentRow) return null;
    if (currentRow.isCrossDevice && currentRow.primaryRemoteDevice) {
      return null;
    }
    return currentRow.originDeviceId || localDeviceLabel;
  }, [currentRow, localDeviceLabel]);

  return (
    <div className="sessions-layout sessions-workspace">
      {/* Single Clean Top Filter Bar */}
      <div className="sessions-toolbar">
        <div className="search-wrap sessions-search-wrap">
          <IconSearch size={14} />
          <input
            id="sessions-search-input"
            ref={searchInputRef}
            type="text"
            className={`input input-sm ${search ? "has-clear" : ""}`}
            aria-label={searchPlaceholder}
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            onKeyDown={handleSearchKeyDown}
            placeholder={searchPlaceholder}
          />
          {search.length > 0 && (
            <button
              type="button"
              className="sp-search-clear"
              aria-label={isZh ? "清空搜索" : "Clear search"}
              onClick={() => {
                setSearch("");
                searchInputRef.current?.focus();
              }}
            >
              <IconX size={10} />
            </button>
          )}
        </div>

        <div className="sessions-toolbar-filters">
          <div
            className="sessions-device-filter chrome"
            role="group"
            aria-label={tr.sessions.filterByDevice}
          >
            <button
              type="button"
              className={`seg-btn tabular ${activeDeviceFilter === "all" ? "active" : ""}`}
              aria-pressed={activeDeviceFilter === "all"}
              onClick={() => setActiveDeviceFilter("all")}
            >
              {isZh
                ? agentScopedTotal > 0
                  ? `全部 ${agentScopedTotal}`
                  : "全部"
                : agentScopedTotal > 0
                  ? `All ${agentScopedTotal}`
                  : "All"}
            </button>
            <button
              type="button"
              className={`seg-btn tabular ${activeDeviceFilter === "remote" ? "active" : ""}`}
              aria-pressed={activeDeviceFilter === "remote"}
              onClick={() => setActiveDeviceFilter("remote")}
            >
              {isZh
                ? remoteCount > 0
                  ? `跨设备 ${remoteCount}`
                  : "跨设备"
                : remoteCount > 0
                  ? `Cross-device ${remoteCount}`
                  : "Cross-device"}
            </button>
            <button
              type="button"
              className={`seg-btn tabular ${activeDeviceFilter === "local" ? "active" : ""}`}
              aria-pressed={activeDeviceFilter === "local"}
              onClick={() => setActiveDeviceFilter("local")}
            >
              {isZh
                ? localCount > 0
                  ? `本机 ${localCount}`
                  : "本机"
                : localCount > 0
                  ? `Local ${localCount}`
                  : "Local"}
            </button>
          </div>

          <AgentSelect
            value={selectedAgent}
            agents={visibleHarnesses}
            countsByAgent={countsByAgent}
            totalCount={allRows.length}
            allLabel={tr.sessions.allAgents}
            ariaLabel={tr.sessions.filterByAgent}
            onChange={onSelectAgent}
          />

          <select
            className="select select-sm sessions-project-select"
            aria-label={isZh ? "按项目筛选" : "Filter by project"}
            value={projectFilter}
            onChange={(e) => setProjectFilter(e.target.value)}
          >
            <option value="all">
              {isZh
                ? `全部项目 (${projectOptions.length})`
                : `All Projects (${projectOptions.length})`}
            </option>
            {projectOptions.map((proj) => (
              <option key={proj.fingerprint} value={proj.fingerprint}>
                {proj.name} ({proj.count})
              </option>
            ))}
          </select>

          <button
            type="button"
            className={`btn btn-sm sessions-group-toggle chrome ${groupByProject ? "active" : ""}`}
            aria-pressed={groupByProject}
            title={
              isZh
                ? groupByProject
                  ? "切换为按时间平铺列表"
                  : "按项目分组折叠展示"
                : groupByProject
                  ? "Switch to chronological list"
                  : "Group sessions by project"
            }
            onClick={toggleGroupByProject}
          >
            <IconFolder size={13} />
            <span>{isZh ? "按项目" : "Grouped"}</span>
          </button>

          <select
            className="select select-sm"
            aria-label={isZh ? "按同步状态筛选" : "Filter by sync status"}
            value={stateFilter}
            onChange={(e) => setStateFilter(e.target.value as "all" | LiveSyncState)}
          >
            <option value="all">{tr.sessions.stateAll}</option>
            <option value="synced">{tr.sessions.stateSynced}</option>
            <option value="modified">{tr.sessions.stateModified}</option>
            <option value="untracked">{tr.sessions.stateUntracked}</option>
          </select>
        </div>
      </div>

      {/* Instant FTS5 Status Strip (shown cleanly when searching) */}
      {search.trim().length > 0 && (
        <div className="fts-search-strip tabular">
          <IconSearch size={12} />
          <span>
            {ftsSearching
              ? tr.sessions.ftsSearching
              : ftsResult
                ? tr.sessions.ftsSearchMeta(
                    ftsResult.sessionHits.length,
                    ftsResult.turnHits.length,
                    ftsResult.durationMs,
                  )
                : tr.sessions.ftsSearchMeta(filtered.length, 0, 1)}
          </span>
        </div>
      )}

      {/* Luminance-Stepped 2-Pane Split */}
      <div className="sessions-split">
        {groupByProject ? (
          <GroupedSessionList
            rows={filtered}
            selectedKey={currentRow?.key ?? null}
            hasSearchQuery={hasSearchQuery}
            localDeviceLabel={localDeviceLabel}
            ftsSnippetByKey={ftsSnippetByKey}
            locale={locale}
            sessionsTr={tr.sessions}
            onSelectSessionKey={onSelectSessionKey}
          />
        ) : (
          <VirtualizedSessionList
            rows={filtered}
            selectedKey={currentRow?.key ?? null}
            filterKey={filterKey}
            hasAnyBadgeRow={hasAnyBadgeRow}
            hasSearchQuery={hasSearchQuery}
            localDeviceLabel={localDeviceLabel}
            ftsSnippetByKey={ftsSnippetByKey}
            locale={locale}
            sessionsTr={tr.sessions}
            scrollToSelectionSeq={scrollToSelectionSeq}
            onSelectSessionKey={onSelectSessionKey}
          />
        )}

        {/* Right Detail Pane — Airy, Title FIRST! */}
        <div className="session-detail-pane">
          {!currentRow ? (
            <div className="empty-state">
              <div className="empty-state-title">{tr.sessions.emptyTitle}</div>
            </div>
          ) : (
            <>
              {/* Title-First Header + Monochrome Primary CTA */}
              <div className="sp-detail-header-wrap">
                <div className="sp-detail-header">
                  <div style={{ minWidth: "min(240px, 100%)", maxWidth: "100%", flex: "1 1 260px" }}>
                    <h2 className="sp-session-detail-title">{currentRow.title}</h2>
                  </div>

                  <div className="sp-session-hero-actions">
                    {!currentRow.isUntrackedLive && (
                      <button
                        type="button"
                        className="btn btn-sm sp-detail-btn-secondary chrome"
                        data-kubai-trigger=""
                        title={tr.sessions.exportSessionGitBtn}
                        onClick={() => void handleExportSessionGitLayout(currentRow)}
                        disabled={exportingGit}
                      >
                        <IconFolder size={14} />
                        <span>
                          {exportingGit
                            ? tr.migration.gitExportingBtn
                            : isZh
                              ? "导出"
                              : "Export"}
                        </span>
                      </button>
                    )}
                    <button
                      type="button"
                      className={`btn btn-sm ${
                        currentRow.isUntrackedLive
                          ? "btn-primary sp-detail-btn-primary"
                          : "sp-detail-btn-secondary"
                      } chrome`}
                      data-kubai-trigger=""
                      title={tr.sessions.snapshotSingle}
                      onClick={() => void handleSnapshot(currentRow)}
                      disabled={snapshotting}
                    >
                      <IconCamera size={14} />
                      <span>
                        {snapshotting
                          ? tr.sessions.snapshotting
                          : isZh
                            ? "快照"
                            : "Snapshot"}
                      </span>
                    </button>
                    {!currentRow.isUntrackedLive && (
                      <button
                        type="button"
                        className="btn btn-sm btn-primary sp-detail-btn-primary chrome"
                        data-kubai-trigger=""
                        title={tr.sessions.restoreTitle}
                        onClick={() => {
                          setDetailTab("restore");
                          requestAnimationFrame(() => {
                            detailTabsSectionRef.current?.scrollIntoView({
                              behavior: "smooth",
                              block: "nearest",
                            });
                          });
                        }}
                      >
                        <IconDownload size={14} />
                        <span>{isZh ? "还原 / 续聊" : "Restore"}</span>
                      </button>
                    )}
                  </div>
                </div>

                <div className="sp-session-hero-meta tabular">
                  <span className="sp-hero-agent">
                    <AgentIcon
                      harness={activeHead?.harness ?? currentRow.harness}
                      variant="bare"
                      size={15}
                    />
                    <span>
                      {getHarnessMeta(activeHead?.harness ?? currentRow.harness).displayName}
                    </span>
                  </span>
                  <span className="sp-meta-sep" aria-hidden="true">
                    ·
                  </span>
                  <span
                    className="mono selectable truncate sp-hero-slug"
                    title={shortenHomePath(currentRow.projectName)}
                  >
                    {formatSessionProjectLabel(currentRow.projectName)} / {currentRow.slug}
                  </span>
                  {currentRow.isCrossDevice && currentRow.primaryRemoteDevice ? (
                    <>
                      <span className="sp-meta-sep" aria-hidden="true">
                        ·
                      </span>
                      <span
                        className="pill-remote-device"
                        title={tr.sessions.remoteDevicesTooltip(
                          currentRow.remoteDeviceIds.join(", "),
                        )}
                      >
                        <span className="truncate">{formatRemoteDeviceLabel(currentRow)}</span>
                      </span>
                    </>
                  ) : detailDeviceLabel ? (
                    <>
                      <span className="sp-meta-sep" aria-hidden="true">
                        ·
                      </span>
                      <span>{detailDeviceLabel}</span>
                    </>
                  ) : null}
                  <span className="sp-meta-sep" aria-hidden="true">
                    ·
                  </span>
                  {currentRow.state === "synced" ? (
                    <span className="sp-hero-sync-inline">
                      <span className="sp-hero-sync-dot" aria-hidden="true" />
                      <span>{tr.sessions.stateSynced}</span>
                    </span>
                  ) : currentRow.state === "modified" ? (
                    <span className="sp-hero-state-amber">{tr.sessions.stateModified}</span>
                  ) : (
                    <span className="sp-hero-state-muted">{tr.sessions.stateUntracked}</span>
                  )}
                </div>
              </div>

              {/* Borderless Fork Tree Card */}
              {!currentRow.isUntrackedLive && headTreeNodes.length > 0 && (
                <div className="head-tree-panel">
                  <div className="head-tree-header">
                    <span className="sp-head-tree-title tabular">
                      <IconBranch size={14} />
                      <span>
                        {isZh
                          ? `多端分支 · ${headTreeNodes.length}`
                          : `Branches · ${headTreeNodes.length}`}
                      </span>
                    </span>
                    {headTreeNodes.length >= 2 && (
                      <button
                        type="button"
                        className="btn btn-sm sp-head-synth-btn chrome"
                        data-kubai-trigger=""
                        title={tr.sessions.synthesizeBtn}
                        onClick={openSynthesizeModal}
                      >
                        {isZh ? "汇总分支" : "Synthesize"}
                      </button>
                    )}
                  </div>

                  <div
                    className="head-tree-list"
                    role="tablist"
                    aria-label={tr.sessions.headsPanelTitle}
                  >
                    {headTreeNodes.map((node) => {
                      const h = node.head;
                      const isActive = activeHead?.headId === h.headId;
                      const isHydrating = hydratingHeadId === h.headId;
                      const needsHydration =
                        h.hasNativeMirror && !h.nativeMirrorHydrated && !h.nativeMirrorRedacted;
                      const vis = getHarnessMeta(h.harness);
                      const statusLabel =
                        h.status === "synthesized"
                          ? tr.sessions.headSynthesized
                          : h.status === "archived"
                            ? tr.sessions.headArchived
                            : tr.sessions.headActive;

                      const branchMetaParts: string[] = [
                        `${h.turnCount} ${isZh ? "轮" : "turns"}`,
                      ];
                      if (node.isCrossHarnessFork) {
                        branchMetaParts.push(tr.sessions.headCrossAgent);
                      } else if (node.isCrossDeviceFork) {
                        branchMetaParts.push(tr.sessions.headCrossDevice);
                      }
                      if (h.status !== "active") {
                        branchMetaParts.push(statusLabel);
                      }

                      return (
                        <div
                          key={h.headId}
                          className={`head-tree-row ${isActive ? "active" : ""}`}
                          style={{ paddingLeft: 8 + Math.min(node.depth, 4) * 20 }}
                        >
                          <button
                            type="button"
                            role="tab"
                            aria-selected={isActive}
                            className="head-tree-select"
                            onClick={() => setSelectedHeadId(h.headId)}
                          >
                            {node.depth > 0 && (
                              <span className="head-tree-connector mono" aria-hidden="true">
                                └
                              </span>
                            )}
                            <AgentIcon harness={h.harness} variant="bare" size={15} />
                            <span className="head-tree-label truncate">
                              {formatHeadLabel(h, vis.displayName)}
                            </span>
                            <span className="tabular head-tree-turns">
                              {branchMetaParts.join(" · ")}
                            </span>
                          </button>

                          <div className="sp-head-row-status">
                            {h.nativeMirrorRedacted ? (
                              <span className="sp-head-status-amber">
                                {tr.sessions.headDlpStripped}
                              </span>
                            ) : needsHydration ? (
                              <button
                                type="button"
                                className="btn btn-sm sp-head-hydrate-btn chrome"
                                data-kubai-trigger=""
                                disabled={Boolean(hydratingHeadId)}
                                onClick={() => void handleHydrateHead(h)}
                              >
                                {isHydrating && <IconSync size={12} className="spin" />}
                                <span>
                                  {isHydrating
                                    ? tr.sessions.hydratingBtn
                                    : isZh
                                      ? "下载镜像"
                                      : "Download"}
                                </span>
                              </button>
                            ) : h.hasNativeMirror && h.nativeMirrorHydrated ? (
                              <span className="sp-head-status-ready">
                                {isZh ? "本地就绪" : "Ready locally"}
                              </span>
                            ) : null}
                          </div>
                        </div>
                      );
                    })}
                  </div>
                </div>
              )}

              {/* Soft Warm-Tinted Plain-Language DLP Banner */}
              {!currentRow.isUntrackedLive && dlpEvents.length > 0 && (
                <div className="dlp-banner-card">
                  <button
                    type="button"
                    className="dlp-banner-toggle chrome"
                    aria-expanded={dlpExpanded}
                    onClick={() => setDlpExpanded((v) => !v)}
                  >
                    <span className="sp-dlp-left">
                      <span className="sp-dlp-icon" aria-hidden="true">
                        <IconShieldCheck size={15} />
                      </span>
                      <span className="sp-dlp-text">
                        <span className="sp-dlp-title tabular">
                          {isZh
                            ? `已脱敏 ${dlpEvents.length} 处敏感信息`
                            : `Redacted ${dlpEvents.length} secrets`}
                        </span>
                        <span className="sp-dlp-reassurance">
                          {isZh ? "仅云端副本脱敏" : "Cloud copies only"}
                        </span>
                      </span>
                    </span>
                    <span className="sp-dlp-action-label">
                      {dlpExpanded
                        ? isZh
                          ? "收起 ↑"
                          : "Hide ↑"
                        : isZh
                          ? "明细 →"
                          : "Details →"}
                    </span>
                  </button>

                  {dlpExpanded && (
                    <div className="dlp-audit-list">
                      {dlpEvents.map((evt) => (
                        <div key={evt.id} className="dlp-audit-row">
                          <div
                            style={{
                              display: "flex",
                              flexWrap: "wrap",
                              alignItems: "center",
                              gap: 6,
                              minWidth: 0,
                            }}
                          >
                            <span className="pill pill-amber mono">{evt.ruleId}</span>
                            <span className="tag-chip">
                              {tr.sessions.dlpTargetLabels[evt.targetKind] ?? evt.targetKind}
                            </span>
                            <span
                              className={`pill ${
                                evt.actionTaken === "blocked"
                                  ? "pill-red"
                                  : evt.actionTaken === "stripped"
                                    ? "pill-amber"
                                    : ""
                              }`}
                            >
                              {tr.sessions.dlpActionLabels[evt.actionTaken] ?? evt.actionTaken}
                            </span>
                            <span
                              className="mono truncate"
                              style={{ fontSize: 12, color: "var(--sp-muted)", maxWidth: 240 }}
                              title={evt.targetRef}
                            >
                              {evt.targetRef}
                            </span>
                          </div>
                          <span
                            className="tabular"
                            style={{ fontSize: 12, color: "var(--sp-muted)", flexShrink: 0 }}
                          >
                            ×{evt.matchCount} · {formatRelativeTime(evt.createdAt, locale)}
                          </span>
                        </div>
                      ))}
                    </div>
                  )}
                </div>
              )}

              {/* Clean Underline Tab Bar + Detail Panels */}
              <div ref={detailTabsSectionRef} className="sp-detail-tabs-section">
                <div
                  className="sp-detail-tabs chrome"
                  role="tablist"
                  aria-label={isZh ? "会话详情视图" : "Session detail views"}
                  onKeyDown={handleDetailTabKeyDown}
                >
                  <button
                    type="button"
                    role="tab"
                    aria-selected={detailTab === "overview"}
                    className={`sp-detail-tab ${detailTab === "overview" ? "active" : ""}`}
                    onClick={() => setDetailTab("overview")}
                  >
                    {tr.sessions.tabOverview}
                  </button>
                  <button
                    type="button"
                    role="tab"
                    aria-selected={detailTab === "restore"}
                    className={`sp-detail-tab ${detailTab === "restore" ? "active" : ""}`}
                    onClick={() => setDetailTab("restore")}
                  >
                    {isZh ? "还原到本地" : "Restore locally"}
                  </button>
                  <button
                    type="button"
                    role="tab"
                    aria-selected={detailTab === "merges"}
                    className={`sp-detail-tab tabular ${detailTab === "merges" ? "active" : ""}`}
                    onClick={() => setDetailTab("merges")}
                  >
                    {isZh
                      ? `同步记录 (${timelineEntries.length})`
                      : `Sync log (${timelineEntries.length})`}
                  </button>
                </div>

                {loadingDetail ? (
                  <div style={{ fontSize: 12.5, color: "var(--sp-muted)", padding: "12px 0" }}>
                    {tr.sessions.loadingDetail}
                  </div>
                ) : currentRow.isUntrackedLive ? (
                  <div className="list">
                    <div className="empty-state">
                      <div className="empty-state-desc">{tr.sessions.untrackedHint}</div>
                      <button
                        type="button"
                        className="btn btn-primary btn-sm"
                        data-kubai-trigger=""
                        style={{ marginTop: 8 }}
                        onClick={() => void handleSnapshot(currentRow)}
                        disabled={snapshotting}
                      >
                        <IconCamera size={13} />
                        <span>{isZh ? "打快照" : tr.sessions.snapshotSingle}</span>
                      </button>
                    </div>
                  </div>
                ) : detailTab === "merges" ? (
                  timelineEntries.length === 0 ? (
                    <div className="list">
                      <div className="empty-state">
                        <div className="empty-state-desc">{tr.sessions.noHistory}</div>
                        <button
                          type="button"
                          className="btn btn-primary btn-sm"
                          style={{ marginTop: 8 }}
                          onClick={() => void handleSnapshot(currentRow)}
                          disabled={snapshotting}
                        >
                          {isZh ? "打快照" : tr.sessions.snapshotSingle}
                        </button>
                      </div>
                    </div>
                  ) : (
                    <div className="sp-commits-stack">
                      {timelineEntries.map((item) => {
                        const kindLabel = item.isMerge
                          ? isZh
                            ? "自动无损合并"
                            : "Auto-merge"
                          : isZh
                            ? "自动快照"
                            : "Auto snapshot";
                        const deltaText = item.turnsDelta
                          ? `${item.turnsDelta}${item.strategy && item.isMerge ? ` · ${item.strategy}` : ""}`
                          : item.strategy;
                        return (
                          <div key={item.id} className="sp-commit-card">
                            <div className="sp-commit-card-head tabular">
                              <span className="mono selectable sp-commit-card-meta">
                                {item.shortSha} · {kindLabel} · {item.device}
                              </span>
                              <span>{formatRelativeTime(item.time, locale)}</span>
                            </div>

                            <div className="sp-commit-card-subject">{item.subject}</div>

                            <div className="sp-commit-card-foot tabular">
                              <span
                                className={
                                  item.isMerge
                                    ? "sp-commit-delta-live"
                                    : "sp-commit-delta-muted"
                                }
                              >
                                {deltaText}
                              </span>
                              <button
                                type="button"
                                className="btn-link chrome sp-commit-history-link"
                                data-kubai-trigger=""
                                onClick={() => onJumpToCommit(item.sha)}
                              >
                                <span>{tr.sessions.openInHistory}</span>
                                <IconArrowUpRight size={12} />
                              </button>
                            </div>
                          </div>
                        );
                      })}
                    </div>
                  )
                ) : detailTab === "overview" ? (
                  <div style={{ display: "flex", flexDirection: "column", gap: 18 }}>
                    <div>
                      <div className="section-bar">
                        <span className="section-label">{tr.sessions.contextHeading}</span>
                      </div>
                      <div
                        className="list selectable"
                        style={{
                          padding: "14px 16px",
                          fontSize: 13,
                          lineHeight: 1.55,
                          whiteSpace: "pre-wrap",
                        }}
                      >
                        {detail?.context?.trim() || (
                          <span style={{ color: "var(--sp-muted)" }}>{tr.sessions.noContext}</span>
                        )}
                      </div>
                    </div>

                    <div>
                      <div className="section-bar">
                        <span className="section-label tabular">
                          {tr.sessions.recentTurnsHeading} ({detail?.turns.length ?? 0})
                        </span>
                      </div>
                      {!detail || detail.turns.length === 0 ? (
                        <div style={{ fontSize: 12.5, color: "var(--sp-muted)" }}>
                          {tr.sessions.noTurns}
                        </div>
                      ) : (
                        <div className="list">
                          {detail.turns.slice(-20).map((turn) => (
                            <div
                              key={turn.id}
                              className="list-row"
                              style={{
                                flexDirection: "column",
                                alignItems: "stretch",
                                gap: 5,
                                padding: "12px 16px",
                              }}
                            >
                              <div
                                style={{
                                  display: "flex",
                                  alignItems: "center",
                                  justifyContent: "space-between",
                                  fontSize: 12,
                                }}
                              >
                                <span
                                  style={{
                                    fontWeight: 600,
                                    color:
                                      turn.role === "user"
                                        ? "var(--sp-fg)"
                                        : turn.role === "assistant"
                                          ? "var(--sp-fg-2)"
                                          : "var(--sp-muted)",
                                  }}
                                >
                                  {turn.role === "user"
                                    ? "User"
                                    : turn.role === "assistant"
                                      ? getHarnessMeta(
                                          turn.sourceHarness ||
                                            activeHead?.harness ||
                                            currentRow.harness,
                                        ).displayName
                                      : turn.role}
                                </span>
                                <span className="tabular" style={{ color: "var(--sp-muted)" }}>
                                  #{turn.sequence} · {formatShortClock(turn.createdAt)}
                                </span>
                              </div>
                              <div
                                className="selectable"
                                style={{
                                  fontSize: 13,
                                  lineHeight: 1.55,
                                  whiteSpace: "pre-wrap",
                                  wordBreak: "break-word",
                                  color: "var(--sp-fg)",
                                }}
                              >
                                {turn.content}
                              </div>
                            </div>
                          ))}
                        </div>
                      )}
                    </div>

                    <div>
                      <div className="section-bar">
                        <span className="section-label tabular">
                          {tr.sessions.artifactsHeading} ({detail?.artifacts.length ?? 0})
                        </span>
                      </div>
                      {!detail || detail.artifacts.length === 0 ? (
                        <div style={{ fontSize: 12.5, color: "var(--sp-muted)" }}>
                          {tr.sessions.noArtifacts}
                        </div>
                      ) : (
                        <div className="list">
                          {detail.artifacts.map((art) => {
                            const isDlpRedacted =
                              Boolean(art.dlpRedacted) ||
                              art.dlpStatus === "stripped_by_policy" ||
                              art.dlpStatus === "redacted";
                            const isNativeMirror =
                              Boolean(art.isNativeMirror) ||
                              art.artifactKind === "native_mirror";
                            return (
                              <div
                                key={art.relativeName}
                                className="list-row"
                                style={{ minHeight: 40, padding: "8px 16px" }}
                              >
                                <span
                                  className="mono selectable truncate"
                                  style={{ fontSize: 12.5, color: "var(--sp-fg)" }}
                                >
                                  {art.relativeName}
                                </span>
                                <div
                                  className="tabular"
                                  style={{
                                    display: "inline-flex",
                                    alignItems: "center",
                                    gap: 10,
                                    flexShrink: 0,
                                  }}
                                >
                                  {isDlpRedacted && (
                                    <span className="sp-head-status-amber">
                                      {tr.sessions.headDlpStripped}
                                    </span>
                                  )}
                                  {isNativeMirror && !isDlpRedacted && (
                                    <span
                                      className={
                                        art.hydrated === false
                                          ? "sp-commit-delta-muted"
                                          : "sp-head-status-ready"
                                      }
                                      style={{ fontSize: 12 }}
                                    >
                                      {art.hydrated === false
                                        ? tr.sessions.headOnDemand
                                        : isZh
                                          ? "本地就绪"
                                          : tr.sessions.headHydrated}
                                    </span>
                                  )}
                                  {art.isBlobPointer && (
                                    <span style={{ fontSize: 12, color: "var(--sp-muted)" }}>
                                      {tr.sessions.blobPointer}
                                    </span>
                                  )}
                                  <span style={{ fontSize: 12, color: "var(--sp-muted)" }}>
                                    {formatBytes(art.sizeBytes)}
                                  </span>
                                </div>
                              </div>
                            );
                          })}
                        </div>
                      )}
                    </div>
                  </div>
                ) : (
                  /* Tab 2: Visual 3-Card Restore & Cross-Agent Handoff */
                  (() => {
                    const originHarness = activeHead?.harness ?? currentRow.harness;
                    const originName = getHarnessMeta(originHarness).displayName;
                    const crossTargetName = getHarnessMeta(crossTarget).displayName;
                    const restoreActionLabel = restoring
                      ? tr.sessions.restoring
                      : restoreMode === "native"
                        ? isZh
                          ? `一键还原到 ${originName}`
                          : `Restore to ${originName}`
                        : restoreMode === "cross"
                          ? isZh
                            ? `一键导入到 ${crossTargetName}`
                            : `Import into ${crossTargetName}`
                          : isZh
                            ? "生成 HANDOFF.md"
                            : "Export HANDOFF.md";

                    return (
                      <div className="list sp-restore-panel">
                        <div className="sp-restore-head">
                          <div className="sp-restore-title">{tr.sessions.restoreTitle}</div>
                          {activeHeadLabel && (
                            <span className="sp-restore-branch">
                              <IconBranch size={12} />
                              <span>{activeHeadLabel}</span>
                            </span>
                          )}
                        </div>

                        <div
                          className="sp-restore-mode-grid"
                          role="radiogroup"
                          aria-label={tr.sessions.targetMode}
                        >
                          <button
                            type="button"
                            role="radio"
                            aria-checked={restoreMode === "native"}
                            className={`sp-restore-card chrome ${
                              restoreMode === "native" ? "active" : ""
                            }`}
                            onClick={() => setRestoreMode("native")}
                          >
                            <div className="sp-restore-card-top">
                              <span className="sp-restore-card-ico">
                                <IconDownload size={14} />
                              </span>
                              <span className="pill pill-green">
                                {isZh ? "推荐" : "Native"}
                              </span>
                            </div>
                            <div className="sp-restore-card-name">
                              {isZh ? "原工具还原" : "Native Restore"}
                            </div>
                            <div className="sp-restore-card-desc">
                              {isZh
                                ? `写回本机 ${originName} 继续聊`
                                : `Write back into local ${originName}`}
                            </div>
                          </button>

                          <button
                            type="button"
                            role="radio"
                            aria-checked={restoreMode === "cross"}
                            className={`sp-restore-card chrome ${
                              restoreMode === "cross" ? "active" : ""
                            }`}
                            onClick={() => setRestoreMode("cross")}
                          >
                            <div className="sp-restore-card-top">
                              <span className="sp-restore-card-ico is-blue">
                                <IconLayers size={14} />
                              </span>
                              <span className="pill sp-pill-blue">
                                {isZh ? "跨 Agent" : "Cross-Agent"}
                              </span>
                            </div>
                            <div className="sp-restore-card-name">
                              {isZh ? "跨工具接力" : "Cross-Agent"}
                            </div>
                            <div className="sp-restore-card-desc">
                              {isZh
                                ? "转换格式导入其他本地工具"
                                : "Convert & import into another agent"}
                            </div>
                          </button>

                          <button
                            type="button"
                            role="radio"
                            aria-checked={restoreMode === "handoff"}
                            className={`sp-restore-card chrome ${
                              restoreMode === "handoff" ? "active" : ""
                            }`}
                            onClick={() => setRestoreMode("handoff")}
                          >
                            <div className="sp-restore-card-top">
                              <span className="sp-restore-card-ico">
                                <IconFolderExport size={14} />
                              </span>
                              <span className="pill">{isZh ? "通用" : "Portable"}</span>
                            </div>
                            <div className="sp-restore-card-name">
                              {isZh ? "导出 HANDOFF.md" : "Export HANDOFF.md"}
                            </div>
                            <div className="sp-restore-card-desc">
                              {isZh
                                ? "生成交接文档，任意工具可用"
                                : "Portable brief for any agent"}
                            </div>
                          </button>
                        </div>

                        {restoreMode === "cross" && (
                          <div className="sp-target-section">
                            <span className="field-label">{tr.sessions.targetAgent}</span>
                            <div
                              className="sp-target-chips"
                              role="radiogroup"
                              aria-label={tr.sessions.targetAgent}
                            >
                              {crossImportTargets.map((h) => {
                                const selected = crossTarget === h;
                                return (
                                  <button
                                    key={h}
                                    type="button"
                                    role="radio"
                                    aria-checked={selected}
                                    className={`sp-target-chip chrome ${
                                      selected ? "active" : ""
                                    }`}
                                    onClick={() => setCrossTarget(h)}
                                  >
                                    <AgentIcon harness={h} variant="bare" size={14} />
                                    <span>{getHarnessMeta(h).displayName}</span>
                                  </button>
                                );
                              })}
                            </div>
                          </div>
                        )}

                        {activeHead?.nativeMirrorRedacted && restoreMode === "native" && (
                          <div className="notice-box notice-amber">
                            <IconShieldCheck size={14} />
                            <span>{tr.sessions.restoreRedactedMirrorHint}</span>
                          </div>
                        )}

                        {activeHead &&
                          activeHead.hasNativeMirror &&
                          !activeHead.nativeMirrorHydrated &&
                          !activeHead.nativeMirrorRedacted &&
                          restoreMode === "native" && (
                            <div className="notice-box notice-neutral">
                              <IconCloudDownload size={14} />
                              <span>{tr.sessions.restoreAutoHydrateHint}</span>
                            </div>
                          )}

                        {originHarness === "antigravity" && restoreMode === "native" && (
                          <div className="notice-box notice-amber">
                            <IconAlert size={14} />
                            <span>{tr.sessions.restoreNativeNote}</span>
                          </div>
                        )}

                        <div className="sp-restore-footer">
                          <button
                            type="button"
                            className="btn btn-primary chrome"
                            onClick={() => void handleRestore(currentRow)}
                            disabled={restoring}
                          >
                            {restoreMode === "cross" ? (
                              <IconLayers size={13} />
                            ) : restoreMode === "handoff" ? (
                              <IconFolderExport size={13} />
                            ) : (
                              <IconDownload size={13} />
                            )}
                            <span>{restoreActionLabel}</span>
                          </button>
                          {activeHead &&
                            activeHead.hasNativeMirror &&
                            !activeHead.nativeMirrorHydrated &&
                            !activeHead.nativeMirrorRedacted && (
                              <button
                                type="button"
                                className="btn sp-head-hydrate-btn chrome"
                                data-kubai-trigger=""
                                disabled={Boolean(hydratingHeadId)}
                                onClick={() => void handleHydrateHead(activeHead)}
                              >
                                <IconCloudDownload size={13} />
                                <span>
                                  {hydratingHeadId === activeHead.headId
                                    ? tr.sessions.hydratingBtn
                                    : isZh
                                      ? "下载镜像"
                                      : tr.sessions.hydrateNowBtn}
                                </span>
                              </button>
                            )}
                        </div>

                        {restoreResult?.restore && (
                          <div className="notice-box notice-green">
                            <IconCheck size={14} />
                            <div
                              style={{
                                display: "flex",
                                flexDirection: "column",
                                gap: 4,
                                minWidth: 0,
                              }}
                            >
                              <div style={{ fontWeight: 600 }}>
                                {tr.sessions.restoreSuccess}
                              </div>
                              {restoreResult.restore.instructions && (
                                <div>{restoreResult.restore.instructions}</div>
                              )}
                              {restoreResult.restore.handoffPath && (
                                <div
                                  style={{
                                    display: "flex",
                                    alignItems: "center",
                                    gap: 8,
                                    marginTop: 2,
                                  }}
                                >
                                  <span className="mono selectable" style={{ fontSize: 12 }}>
                                    {restoreResult.restore.handoffPath}
                                  </span>
                                  <button
                                    type="button"
                                    className="btn-link"
                                    onClick={() =>
                                      onCopyText(restoreResult.restore!.handoffPath!)
                                    }
                                  >
                                    {tr.sessions.copyCmd}
                                  </button>
                                </div>
                              )}
                            </div>
                          </div>
                        )}
                      </div>
                    );
                  })()
                )}
              </div>
            </>
          )}
        </div>
      </div>

      {/* Explicit Synthesize Heads Modal */}
      {synthOpen && (
        <div
          className="modal-backdrop sp-sh-modal-backdrop"
          role="presentation"
          onClick={(e) => {
            if (e.target === e.currentTarget && !synthesizing) {
              setSynthOpen(false);
            }
          }}
        >
          <div
            className="uninstall-modal"
            role="dialog"
            aria-modal="true"
            aria-labelledby="synthesize-modal-title"
          >
            <div className="update-modal-header">
              <div className="update-modal-title-wrap">
                <h2 id="synthesize-modal-title" className="update-modal-title">
                  {tr.sessions.synthesizeModalTitle}
                </h2>
              </div>
              <button
                type="button"
                className="icon-btn plain chrome"
                aria-label={tr.remotes.wizardCancel}
                disabled={synthesizing}
                onClick={() => setSynthOpen(false)}
              >
                <IconX size={11} />
              </button>
            </div>

            <div className="update-modal-body">
              <p className="uninstall-modal-desc">{tr.sessions.synthesizeModalDesc}</p>

              <div>
                <div className="field-label" style={{ marginBottom: 6 }}>
                  {tr.sessions.synthesizeSelectHeads}
                </div>
                <div className="onboard-section-list">
                  {headTreeNodes.map(({ head }) => {
                    const checked = synthHeadIds.includes(head.headId);
                    const vis = getHarnessMeta(head.harness);
                    return (
                      <label
                        key={head.headId}
                        className="onboard-row"
                        style={{ cursor: "pointer", padding: "9px 13px" }}
                      >
                        <div style={{ display: "flex", alignItems: "center", gap: 9, minWidth: 0 }}>
                          <AgentIcon harness={head.harness} variant="bare" size={15} />
                          <div style={{ minWidth: 0 }}>
                            <div className="onboard-row-title truncate">
                              {formatHeadLabel(head, vis.displayName)}
                            </div>
                            <div className="onboard-row-sub tabular">
                              {head.turnCount} {tr.sessions.turnsUnit}
                              {head.forkReason ? ` · ${head.forkReason}` : ""}
                            </div>
                          </div>
                        </div>
                        <input
                          type="checkbox"
                          className="toggle-check"
                          checked={checked}
                          disabled={synthesizing}
                          onChange={(e) => {
                            setSynthHeadIds((prev) =>
                              e.target.checked
                                ? [...prev, head.headId]
                                : prev.filter((id) => id !== head.headId),
                            );
                          }}
                        />
                      </label>
                    );
                  })}
                </div>
              </div>

              <label className="field">
                <span className="field-label">{tr.sessions.synthesizeTargetAgent}</span>
                <select
                  className="select"
                  value={synthTargetHarness}
                  disabled={synthesizing}
                  onChange={(e) => setSynthTargetHarness(e.target.value as HarnessType)}
                >
                  {crossImportTargets.map((h) => (
                    <option key={h} value={h}>
                      {getHarnessMeta(h).displayName}
                    </option>
                  ))}
                </select>
              </label>

              <label className="field">
                <span className="field-label">{tr.sessions.synthesizeSummaryLabel}</span>
                <textarea
                  className="textarea"
                  rows={3}
                  value={synthSummary}
                  disabled={synthesizing}
                  onChange={(e) => setSynthSummary(e.target.value)}
                  placeholder={tr.sessions.synthesizeSummaryPlaceholder}
                />
              </label>
            </div>

            <div className="update-modal-footer">
              <span className="tabular" style={{ fontSize: 12, color: "var(--sp-muted)" }}>
                {synthHeadIds.length} / {headTreeNodes.length}
              </span>
              <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                <button
                  type="button"
                  className="btn chrome"
                  disabled={synthesizing}
                  onClick={() => setSynthOpen(false)}
                >
                  {tr.remotes.wizardCancel}
                </button>
                <button
                  type="button"
                  className="btn btn-primary chrome"
                  disabled={synthesizing || synthHeadIds.length < 2}
                  onClick={() => void handleConfirmSynthesize()}
                >
                  <IconSynthesize size={12} />
                  <span>
                    {synthesizing
                      ? tr.sessions.synthesizingBtn
                      : tr.sessions.synthesizeConfirmBtn}
                  </span>
                </button>
              </div>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
