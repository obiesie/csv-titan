export enum AppMessages {
    // Empty State
    NO_DATA_TITLE = "No Data Loaded",
    NO_DATA_SUBTITLE = "Open a CSV file to begin analysis",

    // Drag & Drop
    DROP_FILE = "Drop CSV file to open",

    // Toasts
    FALLBACK_WARNING = "Failed to parse CSV file as Standard CSV. Will parse quotes as literals.",

    // Dynamic Error Templates (Prefixes/Suffixes)
    INDEXING_FAILED_PREFIX = "Indexing failed: ",
    INDEXING_FAILED_SUFFIX = ". Reverting to Standard mode.",

    CONVERSION_FAILED_PREFIX = "Conversion failed: ",
    CONVERSION_FAILED_SUFFIX = ". Reverting to Safe Mode.",
}
