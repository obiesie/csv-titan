import { useState } from 'react';

interface TitleBarProps {
    onOpenFile: () => void; // Signal to parent to trigger open flow
    fileName: string | null;
    // Header toggle
    // Indexing state
    isIndexing?: boolean;
    isReindexing?: boolean; // Only true when user toggles quote/header
    // Quoting state
    enableQuoting?: boolean;
    onEnableQuotingChange?: (enabled: boolean) => void;
}

export function Titlebar({
    onOpenFile,
    fileName,
    isIndexing = false,
    isReindexing = false,
    enableQuoting = true,
    onEnableQuotingChange
}: TitleBarProps) {
    const [loading] = useState(false);
    // Prevent rapid successive clicks from firing multiple backend calls
    const [quotingPending, setQuotingPending] = useState(false);

    const handleOpen = () => {
        // Delegate completely to parent (App.tsx) which handles the backend command
        onOpenFile();
    };

    const handleQuotingToggle = async () => {
        if (!onEnableQuotingChange || quotingPending || isIndexing) return;
        setQuotingPending(true);
        try {
            const newValue = !enableQuoting;
            await onEnableQuotingChange(newValue);
        } finally {
            setQuotingPending(false);
        }
    };

    return (
        <div data-tauri-drag-region className="h-10 bg-[#121214] border-b border-[#27272A] flex items-center justify-between px-4 select-none shrink-0">
            <div className="flex items-center gap-4">
                {/* Breadcrumbs / File Info */}
                <div className="flex items-center gap-3 text-xs">
                    <button
                        onClick={handleOpen}
                        disabled={loading}
                        className="text-gray-400 hover:text-white transition-colors flex items-center gap-1 px-2 py-1 hover:bg-white/5 rounded"
                    >
                        <span className="cursor-pointer font-medium">{loading ? 'Loading...' : 'Open File...'}</span>
                    </button>

                    {fileName && (
                        <>
                            <div className="h-4 w-[1px] bg-[#27272A]"></div>
                            <span className="text-gray-300 font-medium">{fileName}</span>
                            <span className="bg-[#F97316]/10 text-[#F97316] px-1.5 py-0.5 rounded text-[9px] font-bold border border-[#F97316]/20 tracking-wider">READ ONLY</span>

                            {/* Quoting Switch */}
                            <div className="h-4 w-[1px] bg-[#27272A] mx-1"></div>

                            <div
                                className={`flex items-center gap-2 px-2 py-1 rounded transition-colors ${isIndexing ? 'opacity-50' : 'hover:bg-white/5'
                                    }`}
                                title={enableQuoting
                                    ? "Standard CSV: Quotes enclose fields. Multiline fields supported."
                                    : "Ignore Quotes: Quotes treated as literal characters. Fixes 'swallowed rows'."}
                            >
                                <div className="flex flex-col items-end leading-none">
                                    <span className={`text-[10px] font-bold ${enableQuoting ? 'text-blue-400' : 'text-orange-400'}`}>
                                        {enableQuoting ? 'Standard CSV' : 'Ignore Quotes'}
                                    </span>
                                    {isReindexing && (
                                        <span className="text-[9px] text-[#71717A] flex items-center gap-1">
                                            <span className="w-2 h-2 border-2 border-[#71717A] border-t-transparent rounded-full animate-spin"></span>
                                            Re-indexing...
                                        </span>
                                    )}
                                </div>

                                <button
                                    onClick={handleQuotingToggle}
                                    disabled={isIndexing || !onEnableQuotingChange}
                                    className={`relative w-8 h-4 rounded-full transition-colors duration-200 ease-in-out focus:outline-none ${enableQuoting ? 'bg-blue-500/20 border border-blue-500/50' : 'bg-orange-500/20 border border-orange-500/50'
                                        }`}
                                >
                                    <span
                                        className={`absolute top-0.5 left-0.5 w-2.5 h-2.5 rounded-full shadow-sm transform transition-transform duration-200 ease-in-out ${enableQuoting
                                            ? 'translate-x-4 bg-blue-400'
                                            : 'translate-x-0 bg-orange-500'
                                            }`}
                                    />
                                </button>
                            </div>
                        </>
                    )}
                </div>
            </div>

            <div className="text-[10px] font-mono text-[#71717A] flex items-center gap-2">
                <span className={`w-1.5 h-1.5 rounded-full ${loading ? 'bg-amber-500 animate-pulse' : 'bg-[#F97316]'}`}></span>
                CsvTitan v1.0
            </div>
        </div>
    );
}