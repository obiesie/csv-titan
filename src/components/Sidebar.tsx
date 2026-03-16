import { useState } from 'react';
import { invoke } from '@tauri-apps/api/core';
import { Filter } from '../App';
import { save } from '@tauri-apps/plugin-dialog';
import { toast } from 'sonner';
import { FilterForm } from './FilterForm';

interface SidebarProps {
    activeTab: 'inspector' | 'sql' | 'export';
    onTabChange: (tab: 'inspector' | 'sql' | 'export') => void;
    columns?: string[];
    filters?: Filter[];
    onAddFilter?: (filter: Filter) => void;
    onRemoveFilter?: (id: string) => void;
    onUpdateFilter?: (id: string, next: Partial<Filter>) => void;
    onClearAllFilters?: () => void;
    // Column stats props
    selectedColumn?: string | null;
    stats?: {
        min: string | null;
        max: string | null;
        null_count: number;
        unique_estimate: number;
        dtype: string;
        is_numeric: boolean;
    } | null;
    statsLoading?: boolean;
    statsError?: string | null;
    isSafeMode?: boolean;
    isIndexing?: boolean;
    // Whether parquet conversion is in progress (optional; defaults to false)
    isConverting?: boolean;
    // Total rows for calculating percentages
    totalRows?: number;
    className?: string; // Allow overriding width/bg
}

export function Sidebar({
    activeTab,
    onTabChange,
    columns = [],
    filters = [],
    onAddFilter,
    onRemoveFilter,
    onUpdateFilter,
    onClearAllFilters,
    selectedColumn = null,
    stats = null,
    statsLoading = false,
    statsError = null,
    isSafeMode = false,
    isIndexing = false,
    isConverting = false,
    totalRows = 0,
    className = "",
}: SidebarProps) {
    const [isAdding, setIsAdding] = useState(false);
    const [newFilterCol, setNewFilterCol] = useState('');
    const [newFilterOp, setNewFilterOp] = useState('contains');
    const [newFilterVal, setNewFilterVal] = useState('');

    // Edit state
    const [editingId, setEditingId] = useState<string | null>(null);
    const [editCol, setEditCol] = useState('');
    const [editOp, setEditOp] = useState('contains');
    const [editVal, setEditVal] = useState('');

    // Type detection state (commented out - feature disabled for simplicity)
    // const [detectingTypes, setDetectingTypes] = useState(false);
    // Export state - tracks which export is in progress
    const [exportingType, setExportingType] = useState<'excel' | 'csv' | null>(null);

    const handleExport = async (type: 'excel' | 'csv') => {
        const config = {
            excel: {
                filters: [{ name: 'Excel Workbook', extensions: ['xlsx'] }],
                defaultPath: 'export.xlsx',
                command: 'export_to_excel' as const,
            },
            csv: {
                filters: [{ name: 'CSV', extensions: ['csv'] }],
                defaultPath: 'export.csv',
                command: 'export_to_csv' as const,
            },
        };

        const { filters: dialogFilters, defaultPath, command } = config[type];

        try {
            const filePath = await save({
                filters: dialogFilters,
                defaultPath
            });

            if (!filePath) return;

            setExportingType(type);
            // Send the CURRENT filters so backend knows what to export
            await invoke(command, {
                savePath: filePath,
                filters: filters // Pass current active filters
            });

            toast.success("Export Complete!");
        } catch (e) {
            console.error(e);
            toast.error("Export Failed: " + e);
        } finally {
            setExportingType(null);
        }
    };

    const handleSaveFilter = () => {
        if (!newFilterCol || !newFilterVal || !onAddFilter) return;
        onAddFilter({
            id: Math.random().toString(36).substr(2, 9),
            column: newFilterCol,
            operator: newFilterOp as any,
            value: newFilterVal
        });
        setIsAdding(false);
        setNewFilterVal('');
        setNewFilterCol('');
    };

    const startEdit = (f: Filter) => {
        setEditingId(f.id);
        setEditCol(f.column);
        setEditOp(f.operator);
        setEditVal(f.value);
    };

    const cancelEdit = () => {
        setEditingId(null);
        setEditCol('');
        setEditOp('contains');
        setEditVal('');
    };

    const saveEdit = () => {
        if (!editingId || !onUpdateFilter) { cancelEdit(); return; }
        if (!editCol) { return; }
        onUpdateFilter(editingId, { column: editCol, operator: editOp as any, value: editVal });
        cancelEdit();
    };



    // Default classes if not provided, else merge/override
    // If className is provided, we assume it sets width. If not, default to w-64.
    const containerClasses = className
        ? `${className} flex flex-col shrink-0 h-full`
        : "w-64 bg-[#121214] border-l border-[#27272A] flex flex-col shrink-0 h-full";

    return (
        <div className={containerClasses}>
            {/* Tabs */}
            <div className="flex border-b border-[#27272A] shrink-0">
                {['inspector', 'export'].map((tab) => (
                    <button
                        key={tab}
                        onClick={() => onTabChange(tab as any)}
                        className={`flex-1 py-3 text-[10px] uppercase tracking-wider font-semibold transition-colors
                            ${activeTab === tab
                                ? 'text-white border-b-2 border-[#F97316] bg-white/5'
                                : 'text-[#71717A] hover:text-gray-300 hover:bg-white/[0.02]'}`}
                    >
                        {tab}
                    </button>
                ))}
            </div>

            {/* Content Area */}
            <div className="p-4 flex-1 overflow-y-auto font-sans scrollbar-thin scrollbar-thumb-[#27272A] scrollbar-track-transparent">

                {activeTab === 'inspector' && (
                    <>
                        {/* Safe Mode / Detect Types Banner */}
                        {isSafeMode && (
                            <div className="mb-6 p-3 bg-yellow-500/10 border border-yellow-500/20 rounded flex flex-col gap-2 animate-in fade-in slide-in-from-top-2 duration-300">
                                <div className="flex items-start gap-2">
                                    <span className="text-yellow-500 text-lg leading-none">⚠️</span>
                                    <div>
                                        <h4 className="text-xs font-bold text-white">Raw String Mode</h4>
                                        <p className="text-[10px] text-[#A1A1AA] leading-tight mt-1">
                                            File loaded as text for safety.
                                        </p>
                                    </div>
                                </div>

                            </div>
                        )}

                        {/* Active Filters Section */}
                        <div className="mb-6">
                            <div className="flex items-center justify-between mb-3">
                                <h3 className="text-[10px] uppercase tracking-wider text-[#71717A] font-bold">Active Filters</h3>
                                <div className="flex items-center gap-2">
                                    {filters.length > 0 && onClearAllFilters && (
                                        <button
                                            onClick={onClearAllFilters}
                                            className="text-[10px] text-red-400 hover:text-red-300 transition-colors font-medium"
                                        >
                                            Clear All
                                        </button>
                                    )}
                                    <button
                                        onClick={() => setIsAdding(true)}
                                        disabled={isIndexing || isConverting}
                                        className={`text-[10px] font-medium transition-colors ${(isIndexing || isConverting) ? 'text-gray-500 cursor-not-allowed' : 'text-[#F97316] hover:text-orange-400'}`}
                                        title={isIndexing ? 'Wait for indexing to complete' : isConverting ? 'Wait for optimization to complete' : 'Add filter'}
                                    >
                                        + Add
                                    </button>
                                </div>
                            </div>

                            {isAdding && (
                                <div className="bg-[#1E1E20] p-2 rounded mb-2 border border-[#27272A] flex flex-col gap-2 shadow-lg">
                                    <FilterForm
                                        columns={columns}
                                        column={newFilterCol}
                                        operator={newFilterOp}
                                        value={newFilterVal}
                                        onColumnChange={setNewFilterCol}
                                        onOperatorChange={setNewFilterOp}
                                        onValueChange={setNewFilterVal}
                                        onSave={handleSaveFilter}
                                        onCancel={() => setIsAdding(false)}
                                        saveDisabled={isIndexing || isConverting}
                                        mode="add"
                                    />
                                </div>
                            )}

                            <div className="space-y-2">
                                {filters.length === 0 && !isAdding && (
                                    <div className="text-[10px] text-[#52525B] italic text-center py-4 border border-dashed border-[#27272A] rounded">
                                        No active filters
                                    </div>
                                )}
                                {filters.map(f => (
                                    <div key={f.id} className="bg-[#18181B] border border-[#27272A] rounded p-2 flex flex-col gap-1.5 group hover:border-[#3F3F46] transition-colors shadow-sm">
                                        {editingId === f.id ? (
                                            <>
                                                <div className="flex items-center justify-between">
                                                    <span className="text-[10px] uppercase tracking-wider text-[#71717A]">Edit Filter</span>
                                                    <button onClick={cancelEdit} className="text-[10px] text-gray-500 hover:text-white">Cancel</button>
                                                </div>
                                                <FilterForm
                                                    columns={columns}
                                                    column={editCol}
                                                    operator={editOp}
                                                    value={editVal}
                                                    onColumnChange={setEditCol}
                                                    onOperatorChange={setEditOp}
                                                    onValueChange={setEditVal}
                                                    onSave={saveEdit}
                                                    onCancel={cancelEdit}
                                                    saveDisabled={false}
                                                    mode="edit"
                                                />
                                            </>
                                        ) : (
                                            <>
                                                <div className="flex justify-between items-center">
                                                    <span className="text-xs font-medium text-yellow-500/90">{f.column}</span>
                                                    <div className="flex items-center gap-2">
                                                        <button onClick={() => startEdit(f)} className="text-[10px] text-gray-400 hover:text-white font-medium">Edit</button>
                                                        <button onClick={() => onRemoveFilter && onRemoveFilter(f.id)} className="text-gray-400 hover:text-red-400">×</button>
                                                    </div>
                                                </div>
                                                <div className="flex gap-1.5 items-center">
                                                    <span className="bg-white/5 px-1.5 py-0.5 rounded text-[10px] font-mono text-gray-500 border border-white/5">{f.operator}</span>
                                                    <span className="text-[11px] font-mono text-green-400/90 break-all">{f.value}</span>
                                                </div>
                                            </>
                                        )}
                                    </div>
                                ))}
                            </div>
                        </div>

                        {/* Column Stats Section */}
                        <div className="p-3 bg-[#18181B] rounded border border-[#27272A] shadow-sm">
                            <div className="flex items-center justify-between mb-3 pb-2 border-b border-[#27272A]">
                                <h3 className="text-[10px] text-[#71717A] uppercase tracking-wider font-bold">
                                    Column Stats
                                </h3>
                                {selectedColumn && (
                                    <span className="text-[10px] text-yellow-500 font-mono bg-yellow-500/10 px-1.5 rounded border border-yellow-500/20">{selectedColumn}</span>
                                )}
                            </div>

                            {statsLoading ? (
                                <div className="flex flex-col items-center justify-center py-4 space-y-2">
                                    <div className="w-4 h-4 border-2 border-[#27272A] border-t-[#F97316] rounded-full animate-spin"></div>
                                    <span className="text-[10px] text-[#52525B]">Analyzing...</span>
                                </div>
                            ) : statsError ? (
                                <div className="text-[10px] text-red-400 break-words bg-red-400/5 p-2 rounded border border-red-400/10">
                                    Error: {statsError}
                                </div>
                            ) : !selectedColumn ? (
                                <div className="text-[10px] text-[#52525B] text-center py-4 italic">
                                    Click a column header<br />to view statistics
                                </div>
                            ) : stats ? (
                                <div className="space-y-2">
                                    <div className="grid grid-cols-2 gap-2 text-[10px]">
                                        <div className="bg-black/20 p-1.5 rounded border border-[#27272A]">
                                            <span className="text-[#71717A] block mb-0.5">Type</span>
                                            <span className="font-mono text-gray-300">{stats.is_numeric ? 'Numeric' : 'String'}</span>
                                        </div>
                                        <div className="bg-black/20 p-1.5 rounded border border-[#27272A]">
                                            <span className="text-[#71717A] block mb-0.5">Unique (Est)</span>
                                            <span className="font-mono text-gray-300">{stats.unique_estimate.toLocaleString()}</span>
                                        </div>
                                    </div>

                                    <div className="space-y-1">
                                        <div className="flex justify-between items-center text-[10px] border-b border-[#27272A]/50 pb-1">
                                            <span className="text-[#71717A]">Min</span>
                                            <span className="font-mono text-gray-300 truncate max-w-[8rem]" title={stats.min ?? 'null'}>{stats.min ?? '-'}</span>
                                        </div>
                                        <div className="flex justify-between items-center text-[10px] border-b border-[#27272A]/50 pb-1">
                                            <span className="text-[#71717A]">Max</span>
                                            <span className="font-mono text-gray-300 truncate max-w-[8rem]" title={stats.max ?? 'null'}>{stats.max ?? '-'}</span>
                                        </div>
                                        <div className="flex justify-between items-center text-[10px]">
                                            <span className="text-[#71717A]">Nulls</span>
                                            <span className="font-mono text-orange-400">
                                                {stats.null_count.toLocaleString()}
                                                {totalRows > 0 && (
                                                    <span className="text-[#71717A] ml-1">
                                                        ({((stats.null_count / totalRows) * 100).toFixed(1)}%)
                                                    </span>
                                                )}
                                            </span>
                                        </div>
                                    </div>

                                    {/* Visualization (Optional Placeholder) */}
                                    {stats.is_numeric && (
                                        <div className="mt-3 pt-2 border-t border-[#27272A]">
                                            <div className="h-8 flex items-end gap-[1px] opacity-60">
                                                {[20, 45, 30, 80, 60, 25, 90, 50, 10, 35].map((h, i) => (
                                                    <div key={i} style={{ height: `${h}%` }} className="flex-1 bg-[#F97316] rounded-t-[1px]"></div>
                                                ))}
                                            </div>
                                            <div className="flex justify-between text-[8px] text-[#52525B] mt-1 font-mono">
                                                <span>{stats.min ?? '0'}</span>
                                                <span>{stats.max ?? '100'}</span>
                                            </div>
                                        </div>
                                    )}
                                </div>
                            ) : (
                                <div className="text-[10px] text-[#52525B] text-center py-2 italic">
                                    No stats available
                                </div>
                            )}
                        </div>
                    </>
                )}

                {activeTab === 'export' && (
                    <div className="space-y-4">
                        <div className="p-3 bg-[#18181B] rounded border border-[#27272A]">
                            <h3 className="text-[10px] text-[#71717A] uppercase tracking-wider font-bold mb-2">Export Options</h3>
                            <button
                                onClick={() => handleExport('excel')}
                                disabled={exportingType !== null}
                                className="w-full bg-[#F97316] hover:bg-orange-600 text-white rounded px-3 py-2 text-xs font-medium transition-colors shadow-sm disabled:opacity-50 disabled:cursor-not-allowed flex items-center justify-center gap-2"
                            >
                                {exportingType === 'excel' ? (
                                    <>
                                        <span className="w-3 h-3 border-2 border-current border-t-transparent rounded-full animate-spin"></span>
                                        Exporting...
                                    </>
                                ) : (
                                    'Export to Excel (.xlsx)'
                                )}
                            </button>
                            <button
                                onClick={() => handleExport('csv')}
                                disabled={exportingType !== null}
                                className="w-full bg-[#27272A] hover:bg-[#3F3F46] text-gray-300 rounded px-3 py-2 text-xs font-medium transition-colors mt-2 border border-[#3F3F46] disabled:opacity-50 disabled:cursor-not-allowed flex items-center justify-center gap-2"
                            >
                                {exportingType === 'csv' ? (
                                    <>
                                        <span className="w-3 h-3 border-2 border-current border-t-transparent rounded-full animate-spin"></span>
                                        Exporting...
                                    </>
                                ) : (
                                    'Export to CSV (.csv)'
                                )}
                            </button>
                        </div>
                    </div>
                )}

            </div>
        </div>
    );
}