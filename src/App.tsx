import { useState, useEffect, useRef } from "react";
import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";
import "./App.css";

import { VirtualGrid } from "./components/VirtualGrid";
import { Sidebar } from "./components/Sidebar";
import { Titlebar } from "./components/Titlebar";
import { StatusBar } from "./components/StatusBar";
import { HeaderChoiceModal } from "./components/HeaderChoiceModal";
import { UpdateBanner } from "./components/UpdateBanner";
import { useVersionCheck } from "./hooks/useVersionCheck";
import { Toaster, toast } from 'sonner';
import { AppMessages } from "./messages";

// --- Types ---
export interface Filter {
    id: string;
    column: string;
    operator: 'contains' | '==' | '>' | '<';
    value: string;
}

type ColumnStats = {
    min: string | null;
    max: string | null;
    null_count: number;
    unique_estimate: number;
    dtype: string;
    is_numeric: boolean;
};

type FileStatusPayload = { safeMode: boolean; encoding?: string; enable_quoting?: boolean };
type IndexPayload = { rows: number; enable_quoting?: boolean };
type ConvPayload = {
    percent: number; message: string; enable_quoting?: boolean;
    fallback?: boolean;
    rowCount?: number
};

// --- Empty State Component ---
const EmptyState = () => (
    <div className="h-full flex flex-col items-center justify-center text-[#52525B]">
        <div className="w-16 h-16 mb-4 rounded-full bg-[#18181B] flex items-center justify-center border border-[#27272A]">
            <span className="text-2xl opacity-20">📄</span>
        </div>
        <p className="text-sm font-medium text-gray-400">{AppMessages.NO_DATA_TITLE}</p>
        <p className="text-xs mt-1 opacity-50">{AppMessages.NO_DATA_SUBTITLE}</p>
    </div>
);

function App() {
    // --- State ---
    const [rowCount, setRowCount] = useState(0);
    const [totalFileRows, setTotalFileRows] = useState(0);
    const [fileName, setFileName] = useState<string | null>(null);
    const [fileSize, setFileSize] = useState<number>(0);
    const [safeMode, setSafeMode] = useState(false);
    const [detectedEncoding, setDetectedEncoding] = useState<string | null>(null);
    const [initialData, setInitialData] = useState<any[] | null>(null);

    // Session Management
    const loadSeqRef = useRef(0);
    const activeSeqRef = useRef(0);

    // Drag and Drop state
    const [isDragOver, setIsDragOver] = useState(false);
    const [currentFileKey, setCurrentFileKey] = useState<number>(0);

    // UI
    const [activeTab, setActiveTab] = useState<'inspector' | 'sql' | 'export'>('inspector');
    const [columns, setColumns] = useState<string[]>([]);
    const [filters, setFilters] = useState<Filter[]>([]);
    const [_showRagged] = useState(true);

    // const [hasHeader, setHasHeader] = useState(true); // REPLACED: Managed by backend/file open only
    const [enableQuoting, setEnableQuoting] = useState(true);

    // Status
    const [isIndexing, setIsIndexing] = useState(false);
    const [isReindexing, setIsReindexing] = useState(false);
    const [isConverting, setIsConverting] = useState(false);
    const [conversionProgress, setConversionProgress] = useState<number>(0);

    // Column Stats
    const [selectedColumn, setSelectedColumn] = useState<string | null>(null);
    const [columnStats, setColumnStats] = useState<ColumnStats | null>(null);
    const [statsLoading, setStatsLoading] = useState(false);
    const [statsError, setStatsError] = useState<string | null>(null);
    const [isFiltering, setIsFiltering] = useState(false);
    const [error, setError] = useState<string | null>(null);
    const [loading, setLoading] = useState(false);

    // File Opening (Ask on Open)
    const [pendingFilePath, setPendingFilePath] = useState<string | null>(null);
    const [showHeaderModal, setShowHeaderModal] = useState(false);

    // Refs for sequencing
    const statsReqSeq = useRef(0);
    const filterDebounceRef = useRef<number | null>(null);
    const filterReqSeq = useRef(0);

    const isConvertingRef = useRef(false);

    // Version check for updates
    const { updateAvailable, dismissUpdate, dismissed: updateDismissed, installUpdate, isDownloading: isUpdateDownloading } = useVersionCheck();

    const isSessionValid = (requestSession: number) => {
        return requestSession === activeSeqRef.current;
    };

    // --- Actions ---

    const handleLoadingStart = () => {
        setLoading(true);
        setError(null);
        setInitialData(null);
        setRowCount(0);
        setTotalFileRows(0);
        setFileSize(0);
        setFileName(null);
        setFilters([]);
        setColumns([]);
        setIsIndexing(true);
        setIsReindexing(false);
        setSafeMode(false);
        setEnableQuoting(true);
        setDetectedEncoding(null);
        setActiveTab('inspector');
        setSelectedColumn(null);
        setColumnStats(null);
        setStatsLoading(false);
        setStatsError(null);

        // Increment session seq
        loadSeqRef.current += 1;
        activeSeqRef.current = loadSeqRef.current;
    };

    const resetState = () => {
        setLoading(false);
        setError(null);
        setInitialData(null);

        // Cancel pending ops (by incrementing seq)
        loadSeqRef.current += 1;
        activeSeqRef.current = loadSeqRef.current;

        // Reset refs
        filterDebounceRef.current = null;
        filterReqSeq.current += 1;
        statsReqSeq.current += 1;

        // Reset ALL state
        setRowCount(0);
        setTotalFileRows(0);
        setFileSize(0);
        setFileName(null);
        setFilters([]);
        setColumns([]);
        setIsIndexing(true);
        setIsReindexing(false);
        setSafeMode(false);
        setEnableQuoting(true);
        setDetectedEncoding(null);
        setActiveTab('inspector');
        setSelectedColumn(null);
        setColumnStats(null);
        setStatsLoading(false);
        setStatsError(null);
    };

    // --- File Opening Logic ---

    const initiateFileOpen = (filePath: string) => {
        setPendingFilePath(filePath);
        setShowHeaderModal(true);
    };

    const cancelFileOpen = () => {
        setPendingFilePath(null);
        setShowHeaderModal(false);
    };

    const completeFileOpen = async (hasHeaderChoice: boolean) => {
        if (!pendingFilePath) return;
        const filePath = pendingFilePath;
        setShowHeaderModal(false);

        try {
            handleLoadingStart();
            const name = filePath.split(/[/\\]/).pop() || 'File';

            const count = await invoke<number>('open_file', { path: filePath, hasHeader: hasHeaderChoice });

            try {
                const [initialRowsJson, cols, size] = await Promise.all([
                    invoke<string>('get_initial_rows'),
                    invoke<string[]>('get_columns'),
                    invoke<number>('get_file_size'),
                ]);
                const parsedRows = JSON.parse(initialRowsJson);
                setInitialData(parsedRows);
                setColumns(cols);
                setFileSize(size);
                setFileSize(size);
            } catch (prefetchErr) {
                console.warn('Pre-fetch failed, grid will fetch on mount:', prefetchErr);
                setInitialData(null);
            }

            handleFileLoaded(count, name);

        } catch (err) {
            console.error('Failed to open file:', err);
            setIsIndexing(false);
            setLoading(false);
            setStatsLoading(false);
            setRowCount(0);
            setTotalFileRows(0);
            setError(`Failed to open file: ${err}`);
        } finally {
            setPendingFilePath(null);
        }
    };

    const handleFileLoaded = (count: number, name: string) => {
        activeSeqRef.current = loadSeqRef.current;
        setCurrentFileKey(activeSeqRef.current);

        setRowCount(count);
        setTotalFileRows(count);
        setFileName(name);
        setLoading(false);
    };

    // --- Event Listeners ---

    useEffect(() => {
        const unsubs: Promise<() => void>[] = [];

        // Indexing
        unsubs.push(listen('indexing-started', () => {
            setIsIndexing(true)
        }));

        unsubs.push(listen<IndexPayload>('indexing-finished', (event) => {
            const rows = event.payload.rows;
            if (!isConvertingRef.current) {
                setTotalFileRows(rows);
                setFilters(currentFilters => {
                    if (currentFilters.length === 0) setRowCount(rows);
                    return currentFilters;
                });

                if (typeof event.payload?.enable_quoting === 'boolean') {
                    setEnableQuoting(event.payload.enable_quoting);
                }
            }
            requestAnimationFrame(() => {
                setIsIndexing(false);
                setIsReindexing(false);
            });
        }));

        unsubs.push(listen<string>('indexing-error', async (event) => {
            console.error("Indexing failed:", event.payload);
            toast.error(`${AppMessages.INDEXING_FAILED_PREFIX}${event.payload}${AppMessages.INDEXING_FAILED_SUFFIX}`);

            setEnableQuoting(false);
            let revertStarted = false;
            try {
                revertStarted = await invoke<boolean>('set_enable_quoting', { enable: false });
            } catch (e) {
                console.error("Failed to revert quoting:", e);
            }

            if (!revertStarted) {
                requestAnimationFrame(() => {
                    setIsIndexing(false);
                    setIsReindexing(false);
                });
            }
        }));

        // Conversion
        unsubs.push(listen('conversion-started', () => {
            setIsConverting(true);
            isConvertingRef.current = true;
            setConversionProgress(0);
        }));

        unsubs.push(listen<ConvPayload>('conversion-finished', async (event) => {
            const p = event.payload;
            setIsConverting(false);
            isConvertingRef.current = false;
            setConversionProgress(100);

            if (p.message && p.message.startsWith("Failed:")) {
                toast.error(`${AppMessages.CONVERSION_FAILED_PREFIX}${p.message.replace("Failed: ", "")}${AppMessages.CONVERSION_FAILED_SUFFIX}`);
                setEnableQuoting(false);
                try {
                    await invoke<boolean>('set_enable_quoting', { enable: false });
                } catch (e) {
                    console.error("Failed to revert quoting after conversion fail:", e);
                }
            }

            if (typeof p.rowCount === 'number') {
                setRowCount(p.rowCount);
                setTotalFileRows(p.rowCount);
                setCurrentFileKey(prev => prev + 1);
            }

            if (p.fallback && enableQuoting) {
                toast.warning(AppMessages.FALLBACK_WARNING);
                setEnableQuoting(false);
            } else if (typeof p.enable_quoting === 'boolean') {
                setEnableQuoting(p.enable_quoting);
            }

            invoke<string[]>('get_columns').then(setColumns).catch(console.error);

            setTimeout(() => {
                setConversionProgress(0);
                setIsIndexing(false);
                setIsReindexing(false);
            }, 1000);
        }));

        unsubs.push(listen<ConvPayload>('conversion-progress', (event) => {
            const p = event.payload;
            if (typeof p?.percent === 'number') {
                setConversionProgress(prev => {
                    // Start/Reset allows 0, otherwise strictly monotonic
                    if (p.percent === 0) return 0;
                    return Math.max(prev, p.percent);
                });
            }
        }));

        // File Status
        unsubs.push(listen<FileStatusPayload>('file-status', (event) => {
            const { safeMode, encoding, enable_quoting } = event.payload;
            setSafeMode(safeMode);
            if (encoding) setDetectedEncoding(encoding);
            if (typeof enable_quoting === 'boolean') {
                setEnableQuoting(enable_quoting);
            }
        }));

        // Drag and Drop events
        unsubs.push(listen<{ paths: string[] }>('tauri://drag-drop', (event) => {
            setIsDragOver(false);
            const paths = event.payload.paths;
            if (paths && paths.length > 0) {
                const filePath = paths[0];
                if (filePath.match(/\.(csv|tsv|txt)$/i)) {
                    initiateFileOpen(filePath);
                }
            }
        }));

        unsubs.push(listen('tauri://drag-enter', () => {
            setIsDragOver(true);
        }));

        unsubs.push(listen('tauri://drag-leave', () => {
            setIsDragOver(false);
        }));

        // Open File Menu Command
        unsubs.push(listen<string>('open-file', (event) => {
            if (event.payload) {
                initiateFileOpen(event.payload);
            }
        }));

        return () => { unsubs.forEach(p => p.then(f => f())); };
    }, []);

    // Filter Logic
    useEffect(() => {
        if (!fileName) return;

        if (filterDebounceRef.current) {
            window.clearTimeout(filterDebounceRef.current);
            filterDebounceRef.current = null;
        }

        const sessionAtRequest = activeSeqRef.current;
        const seq = ++filterReqSeq.current;

        if (filters.length === 0) {
            if (totalFileRows > 0) {
                setRowCount(totalFileRows);
                setIsFiltering(true);
                invoke<number>('get_filtered_row_count', { filters: [] }).then(count => {
                    setIsFiltering(false);
                    if (seq === filterReqSeq.current && isSessionValid(sessionAtRequest)) {
                        setRowCount(count);
                    }
                }).catch(e => {
                    console.error(e);
                    setIsFiltering(false);
                });
            }
            return;
        }

        filterDebounceRef.current = window.setTimeout(() => {
            setIsFiltering(true);
            invoke<number>('get_filtered_row_count', { filters }).then(count => {
                setIsFiltering(false);
                if (seq === filterReqSeq.current && isSessionValid(sessionAtRequest)) {
                    setRowCount(count);
                }
            }).catch(e => {
                console.error('Filter error:', e);
                setIsFiltering(false);
            });
        }, 150);

        return () => {
            if (filterDebounceRef.current) window.clearTimeout(filterDebounceRef.current);
        };
    }, [filters, fileName, totalFileRows]);

    const handleHeaderClick = (col: string) => {
        setSelectedColumn(col);
        setStatsLoading(true);
        setStatsError(null);
        setColumnStats(null);

        const seq = ++statsReqSeq.current;
        const sessionAtRequest = activeSeqRef.current;

        invoke<ColumnStats>('get_column_stats', { colName: col })
            .then((stats) => {
                if (seq === statsReqSeq.current && isSessionValid(sessionAtRequest)) {
                    setColumnStats(stats);
                }
            })
            .catch((e) => {
                if (seq === statsReqSeq.current && isSessionValid(sessionAtRequest)) {
                    setStatsError(typeof e === 'string' ? e : (e?.message || 'Failed to load stats'));
                }
            })
            .finally(() => {
                if (seq === statsReqSeq.current && isSessionValid(sessionAtRequest)) {
                    setStatsLoading(false);
                }
            });
    };



    const handleQuotingChange = async (enabled: boolean) => {
        setIsConverting(true);
        setIsIndexing(false);
        setIsReindexing(false);

        try {
            const changed = await invoke<boolean>('set_enable_quoting', { enable: enabled });
            if (!changed) {
                setIsIndexing(false);
                setIsReindexing(false);
            }
        } catch (err) {
            console.error("Failed to set quoting preference:", err);
            setEnableQuoting(!enabled);
            setIsIndexing(false);
            setIsReindexing(false);
        }
    };


    // --- Render ---

    const handleScrollRequest = useRef<{ scrollToRow: (row: number) => void }>(null);

    const handleFilterChange = (newFilters: Filter[]) => {
        setFilters(newFilters);
        handleScrollRequest.current?.scrollToRow(0);
    };

    return (
        <div className={`h-screen w-screen flex flex-col bg-[#0A0A0B] text-white overflow-hidden ${safeMode ? 'border-2 border-yellow-500' : ''} ${isDragOver ? 'ring-4 ring-blue-500 ring-inset' : ''}`}>
            <Toaster position="top-center" theme="dark" closeButton />

            {/* Drag and Drop Overlay */}
            {isDragOver && (
                <div className="absolute inset-0 z-50 bg-blue-500/20 flex items-center justify-center pointer-events-none">
                    <div className="bg-[#1a1a1f] border-2 border-dashed border-blue-500 rounded-xl p-8 text-center">
                        <div className="text-4xl mb-2">📄</div>
                        <p className="text-blue-400 font-medium">{AppMessages.DROP_FILE}</p>
                    </div>
                </div>
            )}

            {/* Update Banner */}
            {updateAvailable && !updateDismissed && (
                <UpdateBanner
                    newVersion={updateAvailable}
                    onDismiss={dismissUpdate}
                    onInstall={installUpdate}
                    isDownloading={isUpdateDownloading}
                />
            )}




            <Titlebar
                fileName={fileName}
                onOpenFile={() => invoke<string | null>('open_file_dialog').then((p) => p && initiateFileOpen(p))}
                isIndexing={isIndexing}
                isReindexing={isReindexing}
                enableQuoting={enableQuoting}
                onEnableQuotingChange={handleQuotingChange}
            />

            <div className="flex-1 flex min-h-0 relative">
                <div className="flex-1 overflow-hidden relative bg-[#0A0A0B] flex flex-col min-w-0">
                    <div className="flex-1 relative overflow-hidden">
                        {loading ? (
                            <div className="h-full flex flex-col items-center justify-center">
                                <div className="spinner mb-4"></div>
                                <p className="text-gray-400 font-medium">Processing {fileName}...</p>
                                {/* Only show progress bar if actively converting */}
                                {isConverting && conversionProgress > 0 && (
                                    <div className="w-64 h-1 bg-[#27272A] rounded-full mt-4 overflow-hidden">
                                        <div
                                            className="h-full bg-blue-500 transition-all duration-300 ease-out"
                                            style={{ width: `${conversionProgress}%` }}
                                        />
                                    </div>
                                )}
                            </div>
                        ) : error ? (
                            <div className="h-full flex flex-col items-center justify-center p-8 text-center">
                                <div className="text-red-500 text-4xl mb-4">⚠️</div>
                                <p className="text-red-400 mb-6 max-w-lg">{error}</p>
                                <button
                                    onClick={resetState}
                                    className="px-4 py-2 bg-[#27272A] hover:bg-[#333] rounded-md text-sm transition-colors"
                                >
                                    Close
                                </button>
                            </div>
                        ) : rowCount > 0 ? (
                            <VirtualGrid
                                key={`${fileName}-${currentFileKey}`}
                                rowCount={rowCount}
                                filters={filters}
                                initialColumns={columns}
                                onScrollRequest={handleScrollRequest}
                                initialData={initialData}
                                onHeaderClick={handleHeaderClick}
                            />
                        ) : (
                            <EmptyState />
                        )}
                    </div>

                    <StatusBar
                        rowCount={rowCount}
                        totalFileRows={totalFileRows}
                        fileSize={fileSize}
                        columnCount={columns.length}
                        fileName={fileName}
                        filtersCount={filters.length}
                        isIndexing={isIndexing}
                        isConverting={isConverting}
                        conversionProgress={conversionProgress}
                        safeMode={safeMode}
                        detectedEncoding={detectedEncoding}
                        isFiltering={isFiltering}
                    />
                </div>

                <Sidebar
                    className="w-80 border-l border-[#27272A] bg-[#121214]"
                    activeTab={activeTab}
                    onTabChange={setActiveTab}
                    columns={columns}
                    filters={filters}
                    onAddFilter={(f) => handleFilterChange([...filters, f])}
                    onRemoveFilter={(id) => handleFilterChange(filters.filter(f => f.id !== id))}
                    onUpdateFilter={(id, next) => handleFilterChange(filters.map(f => f.id === id ? { ...f, ...next } : f))}
                    onClearAllFilters={() => handleFilterChange([])}
                    selectedColumn={selectedColumn}
                    stats={columnStats}
                    statsLoading={statsLoading}
                    statsError={statsError}
                    isSafeMode={safeMode}
                    isIndexing={isIndexing}
                    isConverting={isConverting}
                    totalRows={totalFileRows}
                />
            </div>

            {/* Header Choice Modal */}
            {showHeaderModal && pendingFilePath && (
                <HeaderChoiceModal
                    filename={pendingFilePath.split(/[/\\]/).pop() || 'File'}
                    onConfirm={completeFileOpen}
                    onCancel={cancelFileOpen}
                />
            )}
        </div>
    );
}

export default App;