/**
 * FilterForm - Reusable form for adding/editing filters
 * 
 * Eliminates duplicate markup between Add Filter and Edit Filter modes
 */

interface FilterFormProps {
    /** Available columns to filter on */
    columns: string[];
    /** Current column value */
    column: string;
    /** Current operator value */
    operator: string;
    /** Current filter value */
    value: string;
    /** Called when column changes */
    onColumnChange: (col: string) => void;
    /** Called when operator changes */
    onOperatorChange: (op: string) => void;
    /** Called when value changes */
    onValueChange: (val: string) => void;
    /** Called when form is submitted */
    onSave: () => void;
    /** Called when form is cancelled */
    onCancel: () => void;
    /** Whether save is disabled (e.g., during indexing) */
    saveDisabled?: boolean;
    /** Mode affects styling: 'add' has more prominent inputs */
    mode?: 'add' | 'edit';
}

export function FilterForm({
    columns,
    column,
    operator,
    value,
    onColumnChange,
    onOperatorChange,
    onValueChange,
    onSave,
    onCancel,
    saveDisabled = false,
    mode = 'add',
}: FilterFormProps) {
    // Slightly different padding for add vs edit mode
    const inputPadding = mode === 'add' ? 'p-1.5' : 'p-1';
    const selectPadding = mode === 'add' ? 'p-1.5' : 'p-1';

    return (
        <>
            <select
                className={`bg-black/20 text-xs border border-[#27272A] rounded ${selectPadding} text-gray-300 outline-none w-full focus:border-[#F97316] transition-colors`}
                value={column}
                onChange={(e) => onColumnChange(e.target.value)}
            >
                <option value="">Select Column...</option>
                {columns.map(c => <option key={c} value={c}>{c}</option>)}
            </select>
            <div className="flex gap-1">
                <select
                    className={`bg-black/20 text-[10px] border border-[#27272A] rounded ${selectPadding} text-gray-300 outline-none w-16 focus:border-[#F97316] transition-colors`}
                    value={operator}
                    onChange={(e) => onOperatorChange(e.target.value)}
                >
                    <option value="contains">Has</option>
                    <option value="==">{"="}</option>
                    <option value=">">&gt;</option>
                    <option value="<">&lt;</option>
                </select>
                <input
                    className={`bg-black/20 text-xs border border-[#27272A] rounded ${inputPadding} text-gray-300 outline-none flex-1 min-w-0 focus:border-[#F97316] transition-colors placeholder-gray-600`}
                    placeholder="Value"
                    value={value}
                    onChange={(e) => onValueChange(e.target.value)}
                />
            </div>
            <div className="flex justify-end gap-2 mt-1">
                <button onClick={onCancel} className="text-[10px] text-gray-500 hover:text-gray-300">Cancel</button>
                <button
                    onClick={onSave}
                    disabled={saveDisabled}
                    className={`text-[10px] font-medium ${saveDisabled ? 'text-gray-500 cursor-not-allowed' : 'text-[#F97316] hover:text-orange-400'}`}
                >
                    Save
                </button>
            </div>
        </>
    );
}
