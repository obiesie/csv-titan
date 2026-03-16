import { useMemo } from 'react';
import { BadRowBadge } from './BadRowBadge';

interface StatusBarProps {
    rowCount: number;
    totalFileRows: number;
    fileSize: number;
    columnCount: number;
    fileName: string | null;
    filtersCount: number;
    isIndexing: boolean;
    isConverting: boolean;
    conversionProgress: number;
    safeMode: boolean;
    detectedEncoding: string | null;
    isFiltering?: boolean;
}

export function StatusBar({
    rowCount,
    totalFileRows,
    fileSize,
    columnCount,
    fileName,
    filtersCount,
    isIndexing,
    isConverting,
    conversionProgress,
    safeMode,
    detectedEncoding,
    isFiltering = false,
}: StatusBarProps) {

    const isBusy = isIndexing || isConverting || isFiltering;
    const hasRows = rowCount > 0;
    const isFiltered = filtersCount > 0;

    // DEBUG: Log values to troubleshoot X/Y display


    const dotColor = !hasRows
        ? 'bg-gray-600'
        : isBusy ? 'bg-amber-500 animate-pulse' : 'bg-green-500';

    // Tooltip text (no animation markup)
    const statusTooltip = useMemo(() => {
        if (!hasRows) return 'Idle';
        if (isFiltered) {
            const total = totalFileRows > 0 ? ` / ${totalFileRows.toLocaleString()}` : '';
            const baseText = `Filtered (${rowCount.toLocaleString()}${total})`;
            if (isIndexing) return `${baseText} — Indexing…`;
            if (isFiltering) return `${baseText} — Filtering…`;
            return baseText;
        }
        if (isIndexing) return 'Indexing...';
        if (isFiltering) return 'Filtering...';
        return 'Ready';
    }, [hasRows, isFiltered, isIndexing, isFiltering, rowCount, totalFileRows]);

    // JSX Render logic with animations
    const renderStatusLabel = () => {
        if (!hasRows) return 'Idle';

        if (isFiltered) {
            const total = totalFileRows > 0 ? ` / ${totalFileRows.toLocaleString()}` : '';
            // We can wrap the numbers in span for font-mono if we want, but keeping it simple to match original style
            const baseText = `Filtered (${rowCount.toLocaleString()}${total})`;

            if (isIndexing) {
                return <>{baseText} — Indexing<span className="animate-dots" /></>;
            }
            if (isFiltering) {
                return <>{baseText} — Filtering<span className="animate-dots" /></>;
            }
            return baseText;
        }

        if (isIndexing) return <>Indexing<span className="animate-dots" /></>;
        if (isFiltering) return <>Filtering<span className="animate-dots" /></>;
        return 'Ready';
    };

    const formatBytes = (bytes: number) => {
        if (!bytes || bytes <= 0) return '0 B';
        const units = ['B', 'KB', 'MB', 'GB', 'TB'];
        const i = Math.floor(Math.log(bytes) / Math.log(1024));
        return `${(bytes / Math.pow(1024, i)).toFixed(i < 2 ? 0 : 2)} ${units[i]}`;
    };

    const Divider = () => <div className="h-3 w-[1px] bg-[#27272A] shrink-0"></div>;

    return (
        <div className="h-6 bg-[#161618] border-t border-[#27272A] flex items-center px-3 text-[10px] text-[#71717A] select-none shrink-0 gap-4 overflow-hidden">

            {/* Status Indicator */}
            <div className="flex items-center gap-2 min-w-0">
                <span className={`w-1.5 h-1.5 rounded-full shrink-0 ${dotColor}`}></span>
                <span
                    className={`truncate max-w-[300px] ${isBusy && hasRows ? 'text-amber-500' : ''}`}
                    title={statusTooltip}
                >
                    {renderStatusLabel()}
                </span>
            </div>

            <Divider />
            <div className="whitespace-nowrap">
                Rows: <span className="text-gray-300 font-mono">
                    {isFiltered
                        ? `${rowCount.toLocaleString()} / ${totalFileRows > 0 ? totalFileRows.toLocaleString() : '—'}`
                        : rowCount.toLocaleString()}
                </span>
            </div>

            <Divider />
            <div className="whitespace-nowrap">Size: <span className="text-gray-300 font-mono">{formatBytes(fileSize)}</span></div>

            <Divider />
            <div className="whitespace-nowrap">Cols: <span className="text-gray-300 font-mono">{columnCount}</span></div>

            <Divider />


            {/* Spacer */}
            <div className="flex-1"></div>

            {safeMode && (
                <div className="text-[10px] text-yellow-400 whitespace-nowrap">
                    Safe Mode{detectedEncoding ? ` (${detectedEncoding})` : ''}
                </div>
            )}

            {/* Optimizing indicator (only when converting and not indexing) */}
            {isConverting && !isIndexing && (
                <div className="text-[10px] text-amber-500/80 flex items-center gap-2 min-w-0">
                    <span className="whitespace-nowrap">Optimizing</span>
                    <div className="w-16 h-1 bg-[#27272A] rounded overflow-hidden shrink-0">
                        <div
                            className="h-full bg-amber-500"
                            style={{ width: `${Math.min(100, Math.max(0, Math.round(conversionProgress || 0)))}%` }}
                        />
                    </div>
                </div>
            )}

            <BadRowBadge />

            <div className="opacity-50 truncate max-w-[200px]">{fileName || "No File"}</div>
        </div>
    );
}