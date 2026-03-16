import { useRef, useEffect, useLayoutEffect, useState, useMemo } from 'react';
import { invoke } from '@tauri-apps/api/core';
import { toast } from 'sonner';

interface VirtualGridProps {
    rowCount: number;
    // Filters handled by parent
    // calling 'apply_filter' and updating rowCount.
    // But we keep it as a dependency to clear cache.
    filters?: any;
    onHeaderClick?: (column: string) => void;
    showRagged?: boolean;
    initialData?: any[] | null;
    initialColumns?: string[] | null;
    onScrollRequest?: React.MutableRefObject<{ scrollToRow: (row: number) => void } | null>;
}

const DEFAULT_COL_WIDTH = 140;
const WIDE_ID_COL_WIDTH = 420; // further increased to fit very large numeric IDs / UUIDs
const MIN_ROW_NUM_WIDTH = 72; // increased minimum so larger row numbers remain fully visible
const ROW_HEIGHT = 28;
const HEADER_HEIGHT = 56; // Increased to allow multi-line headers
const HEADER_BORDER = 1; // visual 1px border under header
const HEADER_TOTAL = HEADER_HEIGHT + HEADER_BORDER; // total space header occupies
const PAGE_SIZE = 500; // Fetch 500 rows at a time
const DEBOUNCE_MS = 200; // Debounce network requests while user is dragging

export function VirtualGrid({ rowCount, filters, onHeaderClick, showRagged = true, initialData, initialColumns, onScrollRequest }: VirtualGridProps) {
    // Outer wrapper that does not scroll horizontally; used to anchor overlays
    const wrapperRef = useRef<HTMLDivElement>(null);
    // Inner container that handles horizontal scrolling and content
    const containerRef = useRef<HTMLDivElement>(null);

    const [scrollTop, setScrollTop] = useState(0);
    const [containerHeight, setContainerHeight] = useState(0);
    // Columns are now fully controlled via props
    const columns = initialColumns || [];

    // Cache: Map PageIndex -> Array of Rows
    const [dataCache, setDataCache] = useState<Record<number, any[]>>({} as Record<number, any[]>);

    // Seed cache with initialData IMMEDIATELY (before paint)
    // Use useLayoutEffect to ensure this runs synchronously after mount
    useLayoutEffect(() => {
        if (initialData && initialData.length > 0) {
            setDataCache(prev => {
                // Only seed if cache is empty (first mount)
                if (Object.keys(prev).length === 0) {
                    return { 0: initialData } as Record<number, any[]>;
                }
                return prev;
            });
        } else if (initialData === null) {
            // Clear cache when initialData is explicitly set to null (e.g., header toggle)
            setDataCache({});
        }
    }, [initialData]);

    // Tracking in-flight requests to prevent double-fetching
    const [fetchingPages, setFetchingPages] = useState<Set<number>>(new Set());

    // Versioning for in-flight requests to avoid stale updates after filters/rowCount change
    const requestVersionRef = useRef(0);

    // Dragging state for custom vertical scrollbar
    const isDraggingRef = useRef(false);
    const startYRef = useRef(0);
    const startThumbOffsetRef = useRef(0);

    // Helper to compute geometry used by the scrollbar and virtualization
    const getScrollGeometry = () => {
        const visibleHeight = Math.max(0, containerHeight - HEADER_TOTAL);
        const contentHeight = Math.max(1, rowCount * ROW_HEIGHT);
        const maxScroll = Math.max(0, contentHeight - visibleHeight);
        const trackHeight = visibleHeight; // track sized to visible area
        const thumbHeight = Math.max(20, (visibleHeight / contentHeight) * trackHeight);
        const maxThumbOffset = Math.max(0, trackHeight - thumbHeight);
        // Map current scrollTop to thumbOffset (guard divide-by-zero)
        const thumbOffset = maxScroll > 0 ? (scrollTop / maxScroll) * maxThumbOffset : 0;
        return { visibleHeight, contentHeight, maxScroll, trackHeight, thumbHeight, maxThumbOffset, thumbOffset };
    };

    // Global drag listeners (must be top-level to obey Rules of Hooks)
    useEffect(() => {
        const onMove = (e: MouseEvent) => {
            if (!isDraggingRef.current) return;
            const { maxThumbOffset: maxT, maxScroll: maxS } = getScrollGeometry();
            if (maxS === 0) return;
            const delta = e.clientY - startYRef.current;
            let nextThumb = startThumbOffsetRef.current + delta;
            nextThumb = Math.max(0, Math.min(nextThumb, maxT));
            const nextScrollTop = (maxT > 0) ? (nextThumb / maxT) * maxS : 0;
            setScrollTop(nextScrollTop);
            const sel = window.getSelection();
            if (sel && sel.removeAllRanges) sel.removeAllRanges();
        };
        const onUp = async () => {
            if (!isDraggingRef.current) return;
            isDraggingRef.current = false;
            const body = document.body as HTMLBodyElement;
            if (body) body.style.userSelect = '';

            // If user dragged to the end, snap to the last non-empty page using exact counts
            const { maxScroll } = getScrollGeometry();
            const atEnd = Math.abs(scrollTop - maxScroll) < ROW_HEIGHT; // within one row of end
            if (atEnd) {
                try {
                    let total = rowCount;
                    if (filters && Array.isArray(filters) && filters.length > 0) {
                        // Ask backend for the exact filtered count once
                        total = await invoke<number>('get_filtered_row_count', { filters });
                    }
                    const maxStartIdx = Math.max(0, Math.min(total, total - PAGE_SIZE));
                    const desiredScrollTop = Math.min(maxScroll, maxStartIdx * ROW_HEIGHT);
                    if (!Number.isNaN(desiredScrollTop)) {
                        setScrollTop(desiredScrollTop);
                    }
                } catch (e) {
                    console.warn('Could not compute exact end position:', e);
                }
            }
        };
        window.addEventListener('mousemove', onMove);
        window.addEventListener('mouseup', onUp);
        return () => {
            window.removeEventListener('mousemove', onMove);
            window.removeEventListener('mouseup', onUp);
        };
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [containerHeight, rowCount, scrollTop, filters]);

    // 1. Setup Resize Observer on the stable outer wrapper
    useEffect(() => {
        if (!wrapperRef.current) return;
        const observer = new ResizeObserver(entries => {
            setContainerHeight(entries[0].contentRect.height);
        });
        observer.observe(wrapperRef.current);
        return () => observer.disconnect();
    }, []);

    // 2. Expose scrollToRow via ref
    useEffect(() => {
        if (onScrollRequest) {
            onScrollRequest.current = {
                scrollToRow: (row: number) => {
                    const { maxScroll } = getScrollGeometry();
                    const targetTop = row * ROW_HEIGHT;
                    setScrollTop(Math.max(0, Math.min(targetTop, maxScroll)));
                }
            };
        }
    }, [onScrollRequest, containerHeight, rowCount]);

    // 2. Columns are now controlled via initialColumns prop - no fetching needed

    // 3. Clear Cache on Filter Change or New File
    //    Skip on first mount ONLY if we have initialData
    const isFirstMount = useRef(true);
    useEffect(() => {
        if (isFirstMount.current) {
            isFirstMount.current = false;
            // Only skip cache clearing if we actually have initialData
            if (initialData && initialData.length > 0) {
                return;
            }
        }
        // Invalidate any in-flight requests
        requestVersionRef.current += 1;
        setDataCache({});
        setFetchingPages(new Set());
        setFailedPages(new Set());
        setScrollTop(0);
    }, [rowCount, filters]);

    // Failed pages cache to prevent infinite retry loops
    const [failedPages, setFailedPages] = useState<Set<number>>(new Set());

    // 4. Scroll Event Handler (Virtualization Driver)
    const handleWheel = (e: React.WheelEvent) => {
        const { maxScroll } = getScrollGeometry();

        setScrollTop(prev => {
            // DeltaY is usually usually small, but let's clamp it
            let next = prev + e.deltaY;
            return Math.max(0, Math.min(next, maxScroll));
        });
    };

    // 5. Calculate Visible Range
    const startIndex = Math.floor(scrollTop / ROW_HEIGHT);
    // Add buffer rows (+5) to prevent white flicker while scrolling
    const visibleCount = Math.ceil((Math.max(0, containerHeight - HEADER_TOTAL)) / ROW_HEIGHT) + 5;

    // Determine which "Pages" (Chunks) we need - MEMOIZED to prevent unnecessary effect triggers
    const pagesNeeded = useMemo(() => {
        const pages = new Set<number>();
        for (let i = 0; i < visibleCount; i++) {
            const idx = startIndex + i;
            if (idx < rowCount) {
                pages.add(Math.floor(idx / PAGE_SIZE));
            }
        }
        return pages;
    }, [startIndex, visibleCount, rowCount]);

    // 6. Data Fetching Effect
    useEffect(() => {
        // Filter out pages that are already cached, already fetching, OR previously failed
        const missingPages = Array.from(pagesNeeded).filter(p => !dataCache[p] && !fetchingPages.has(p) && !failedPages.has(p));

        if (missingPages.length === 0) return;

        const timer = setTimeout(() => {
            // Mark as fetching immediately to prevent duplicate requests
            setFetchingPages(prev => {
                const next = new Set(prev);
                missingPages.forEach(p => next.add(p));
                return next;
            });

            // Fetch each missing page (debounced batch)
            const currentVersion = requestVersionRef.current;
            missingPages.forEach(pageIndex => {
                const start = pageIndex * PAGE_SIZE; // tauri command expects 'start'

                // Pass filters from props so backend can run filtered path
                invoke<string>('get_rows', { start, limit: PAGE_SIZE, filters: filters ?? [], columns: null })
                    .then(jsonStr => {
                        // Ignore responses from stale requests
                        if (requestVersionRef.current !== currentVersion) return;
                        const rows = JSON.parse(jsonStr);
                        setDataCache(prev => {
                            // Double-check version inside state update to avoid race
                            if (requestVersionRef.current !== currentVersion) return prev;

                            const nextVal = {
                                ...prev,
                                [pageIndex]: rows
                            };

                            // Cache Eviction Strategy: Cap at 200 pages (~100k rows)
                            // This prevents unbounded memory growth on 91M row files.
                            const MAX_PAGES = 200;
                            const keys = Object.keys(nextVal);
                            if (keys.length > MAX_PAGES) {
                                // Compute distance from current pageIndex
                                const numericKeys = keys.map(Number);
                                numericKeys.sort((a, b) => Math.abs(a - pageIndex) - Math.abs(b - pageIndex));

                                // Keep the closest X pages, prune the rest
                                const PRUNE_TARGET = 150;
                                const keep = new Set(numericKeys.slice(0, PRUNE_TARGET));

                                const pruned: Record<number, any[]> = {};
                                for (const k of numericKeys) {
                                    if (keep.has(k)) {
                                        pruned[k] = nextVal[k];
                                    }
                                }
                                return pruned;
                            }

                            return nextVal;
                        });
                    })
                    .catch(err => {
                        console.error(`Failed to fetch page ${pageIndex}`, err);
                        toast.error(`Failed to load data rows: ${err}`);
                        // Mark page as failed to prevent infinite retries
                        setFailedPages(prev => {
                            const next = new Set(prev);
                            next.add(pageIndex);
                            return next;
                        });
                    })
                    .finally(() => {
                        // Also guard finishing against stale version so we don't toggle flags incorrectly
                        if (requestVersionRef.current === currentVersion) {
                            setFetchingPages(prev => {
                                const next = new Set(prev);
                                next.delete(pageIndex);
                                return next;
                            });
                        }
                    });
            });
        }, DEBOUNCE_MS);

        return () => clearTimeout(timer);
    }, [pagesNeeded, dataCache, fetchingPages, filters, failedPages]); // include filters to refetch on change

    // 7. Render Helpers
    const offsetY = scrollTop % ROW_HEIGHT;
    // Compute per-column widths (widen id-like columns to accommodate large values/uuids)
    const colWidths = useMemo(() => {
        const isWideId = (name: string) => {
            const n = name.toLowerCase();
            return n === 'id' || n.endsWith('_id') || n.includes('uuid') || n.includes('guid');
        };
        return columns.map(c => (isWideId(c) ? WIDE_ID_COL_WIDTH : DEFAULT_COL_WIDTH));
    }, [columns]);

    // Dynamically size the row-number column so all digits are visible
    const rowNumWidth = useMemo(() => {
        const digits = Math.max(2, String(rowCount || 0).length);
        // Approximate monospace char width at text-xs and add breathing room
        const approxCharPx = 8;
        const sidePaddingPx = 16;
        const calculated = sidePaddingPx + digits * approxCharPx;
        return Math.max(MIN_ROW_NUM_WIDTH, calculated);
    }, [rowCount]);

    const totalWidth = rowNumWidth + (colWidths.reduce((a, b) => a + b, 0)) + 100;

    return (
        <div ref={wrapperRef} className="w-full h-full relative">
            <div
                ref={containerRef}
                className="w-full h-full bg-[#0A0A0B] text-[#EDEDED] font-mono text-xs overflow-x-auto overflow-y-hidden relative"
                onWheel={handleWheel}
                onScroll={(e) => {
                    // Native horizontal scroll, virtual vertical scroll
                    // Identify if the container has accidentally scrolled vertically (e.g. via focus or browser quirk)
                    // and force it back to 0 to preserve the virtual coordinates.
                    if (e.currentTarget.scrollTop !== 0) {
                        e.currentTarget.scrollTop = 0;
                    }
                }}
            >
                {/* Horizontal scroll wrapper */}
                <div className="relative" style={{ width: totalWidth, height: '100%' }}>
                    {/* Header (stays aligned with horizontal scroll) */}
                    <div className="absolute top-0 left-0 z-20 flex bg-[#161618] border-b border-[#27272A] text-[#71717A]" style={{ height: HEADER_HEIGHT, width: totalWidth }}>
                        <div className="shrink-0 flex items-center justify-center border-r border-[#27272A] bg-[#161618]" style={{ width: rowNumWidth }}>#</div>
                        {columns.map((col, idx) => (
                            <div
                                key={col}
                                className="shrink-0 px-3 py-1 flex items-center border-r border-[#27272A] hover:bg-white/5 cursor-pointer select-none"
                                style={{ width: colWidths[idx] }}
                                onClick={() => onHeaderClick && onHeaderClick(col)}
                                title={`View stats for ${col}`}
                            >
                                <span className="line-clamp-2 leading-tight text-left">{col}</span>
                            </div>
                        ))}
                    </div>

                    {/* Grid Area */}
                    <div className="absolute left-0" style={{ right: 0, bottom: 0, top: HEADER_TOTAL, width: totalWidth }}>
                        {/* Wait for layout calculation */}
                        {containerHeight > ROW_HEIGHT && Array.from({ length: visibleCount }).map((_, i) => {
                            const rowIndex = startIndex + i;
                            if (rowIndex >= rowCount) return null;

                            const pageIndex = Math.floor(rowIndex / PAGE_SIZE);
                            const rowInPage = rowIndex % PAGE_SIZE;
                            // Use cache if available, otherwise fallback to initialData for page 0
                            const pageData = dataCache[pageIndex] ?? (pageIndex === 0 ? initialData : undefined);
                            const rowData = pageData?.[rowInPage];
                            const top = (i * ROW_HEIGHT) - offsetY;

                            const isRagged = !!(rowData && (rowData as any).__ragged);
                            return (
                                <div
                                    key={rowIndex}
                                    className={`absolute flex border-b border-[#27272A]/50 hover:bg-white/5 transition-colors ${showRagged && isRagged ? 'ring-1 ring-amber-500' : ''}`}
                                    style={{
                                        top: top,
                                        height: ROW_HEIGHT,
                                        width: totalWidth
                                    }}
                                    title={showRagged && isRagged ? 'Ragged row' : undefined}
                                >
                                    {/* Row Number */}
                                    <div className="shrink-0 flex items-center justify-center border-r border-[#27272A] text-[#444] bg-[#0F0F11]" style={{ width: rowNumWidth }}>
                                        {rowIndex + 1}
                                    </div>

                                    {/* Data Cells */}
                                    {rowData ? columns.map((col, cIdx) => (
                                        <div key={cIdx} className="shrink-0 px-3 flex items-center border-r border-[#27272A]" style={{ width: colWidths[cIdx] }}>
                                            {/* Scrollable cell content */}
                                            <div className="w-full h-full overflow-auto whitespace-pre leading-none pt-1">
                                                {rowData[col] === null ? <span className="text-orange-500/50 italic">null</span> :
                                                    !isNaN(Number(rowData[col])) && rowData[col] !== '' ? <span className="text-blue-400">{rowData[col]}</span> :
                                                        <span className="text-gray-300">{rowData[col]}</span>}
                                            </div>
                                        </div>
                                    )) : (
                                        /* Loading Skeleton Row */
                                        <div className="flex items-center px-4 text-gray-700 italic w-full">Loading...</div>
                                    )}
                                </div>
                            );
                        })}
                    </div>
                </div>
            </div>
            {/* Custom Scrollbar Overlay (vertical) anchored to wrapper */}
            {rowCount > 0 && (() => {
                const { trackHeight, thumbHeight, thumbOffset, maxScroll } = getScrollGeometry();

                const onThumbMouseDown = (e: React.MouseEvent) => {
                    if (maxScroll === 0) return; // nothing to scroll
                    e.preventDefault();
                    isDraggingRef.current = true;
                    startYRef.current = e.clientY;
                    startThumbOffsetRef.current = thumbOffset;
                    // prevent text selection while dragging
                    const body = document.body as HTMLBodyElement;
                    if (body) body.style.userSelect = 'none';
                };

                return (
                    <div className="absolute right-0.5 bottom-1 w-2.5 z-50 pointer-events-auto" style={{ top: HEADER_TOTAL }}>
                        <div
                            className="w-full bg-[#27272A]/40 rounded-full"
                            style={{ height: `${trackHeight}px` }}
                        >
                            <div
                                className="w-full bg-[#27272A] hover:bg-[#3F3F46] active:bg-[#52525B] rounded-full transition-colors will-change-transform cursor-pointer"
                                style={{ height: `${thumbHeight}px`, transform: `translateY(${thumbOffset}px)` }}
                                onMouseDown={onThumbMouseDown}
                            />
                        </div>
                    </div>
                );
            })()}
        </div>
    );
}