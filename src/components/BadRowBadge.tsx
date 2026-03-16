import { useState, useEffect } from 'react';
import { listen } from '@tauri-apps/api/event';
import { invoke } from '@tauri-apps/api/core';
import { save } from '@tauri-apps/plugin-dialog';
import './BadRowBadge.css';

interface BadRowBadgeProps {
    className?: string;
}

interface QuarantinedRow {
    line_number: number;
    raw_content: string;
    error_msg: string;
}

export function BadRowBadge({ className = '' }: BadRowBadgeProps) {
    const [badRowCount, setBadRowCount] = useState(0);
    const [showModal, setShowModal] = useState(false);
    const [isExporting, setIsExporting] = useState(false);
    const [badRows, setBadRows] = useState<QuarantinedRow[]>([]);
    const [isLoadingRows, setIsLoadingRows] = useState(false);

    useEffect(() => {
        // Listen for bad rows detected during conversion
        const unlistenBadRows = listen<number>('bad-rows-detected', (event) => {
            setBadRowCount(event.payload);
        });

        // Also re-fetch when conversion finishes (in case event was missed)
        const unlistenConversion = listen('conversion-finished', () => {
            invoke<number>('get_bad_row_count').then((count) => {
                setBadRowCount(count);
            }).catch(() => { });
        });

        // Listen for bad-rows-updated (emitted AFTER session is updated, fixes race condition)
        const unlistenBadRowsUpdated = listen<number>('bad-rows-updated', (event) => {
            setBadRowCount(event.payload);
        });

        // Listen for quality scan completion (captures ALL bad rows)
        const unlistenQualityScan = listen('quality-scan-finished', () => {
            invoke<number>('get_bad_row_count').then((count) => {
                setBadRowCount(count);
            }).catch(() => { });
        });

        // Reset when indexing starts (new file opened)
        const unlistenIndexing = listen('indexing-started', () => {
            setBadRowCount(0);
            setBadRows([]);
        });

        // Initial fetch
        invoke<number>('get_bad_row_count').then((count) => {
            setBadRowCount(count);
        }).catch(() => { });

        return () => {
            unlistenBadRows.then(fn => fn());
            unlistenConversion.then(fn => fn());
            unlistenBadRowsUpdated.then(fn => fn());
            unlistenQualityScan.then(fn => fn());
            unlistenIndexing.then(fn => fn());
        };
    }, []);

    useEffect(() => {
        if (showModal && badRowCount > 0) {
            setIsLoadingRows(true);
            invoke<QuarantinedRow[]>('get_bad_rows', { start: 0, limit: 10 })
                .then(rows => setBadRows(rows))
                .catch(err => console.error("Failed to load bad rows", err))
                .finally(() => setIsLoadingRows(false));
        }
    }, [showModal, badRowCount]);

    const handleBadgeClick = () => {
        if (badRowCount > 0) {
            setShowModal(true);
        }
    };

    const handleExport = async () => {
        setIsExporting(true);
        try {
            const path = await save({
                filters: [{ name: 'CSV', extensions: ['csv'] }],
                defaultPath: 'bad_rows.csv',
            });
            if (path) {
                const count = await invoke<number>('export_bad_rows', { outputPath: path });
                alert(`Exported ${count} bad rows to ${path}`);
                setShowModal(false);
            }
        } catch (e) {
            console.error('Export failed:', e);
            alert('Export failed: ' + e);
        } finally {
            setIsExporting(false);
        }
    };

    if (badRowCount === 0) {
        return null;
    }

    return (
        <>
            <div
                className={`bad-row-badge ${className}`}
                onClick={handleBadgeClick}
                title={`${badRowCount.toLocaleString()} rows could not be parsed. Click to view details.`}
                style={{ cursor: 'pointer' }}
            >
                <span className="bad-row-icon">⚠️</span>
                <span className="bad-row-count">{badRowCount.toLocaleString()} bad rows</span>
            </div>

            {showModal && (
                <div className="bad-row-modal-overlay" onClick={() => setShowModal(false)}>
                    <div className="bad-row-modal" onClick={(e) => e.stopPropagation()} style={{ width: '800px', maxWidth: '90%' }}>
                        <div className="bad-row-modal-header">
                            <h3>⚠️ {badRowCount.toLocaleString()} Malformed Rows</h3>
                            <button className="close-btn" onClick={() => setShowModal(false)}>×</button>
                        </div>
                        <div className="bad-row-modal-body">
                            <p className="modal-desc">
                                The following rows (preview of first 10) could not be parsed correctly.
                            </p>

                            <div className="bad-row-preview" style={{
                                backgroundColor: '#1E1E1E',
                                padding: '10px',
                                borderRadius: '4px',
                                marginBottom: '15px',
                                maxHeight: '300px',
                                overflowY: 'auto',
                                fontFamily: 'monospace',
                                fontSize: '12px'
                            }}>
                                {isLoadingRows ? (
                                    <div style={{ color: '#888' }}>Loading preview...</div>
                                ) : badRows.length > 0 ? (
                                    <table style={{ width: '100%', borderCollapse: 'collapse' }}>
                                        <thead>
                                            <tr style={{ borderBottom: '1px solid #333', textAlign: 'left' }}>
                                                <th style={{ padding: '4px', width: '60px', color: '#888' }}>Line</th>
                                                <th style={{ padding: '4px', width: '150px', color: '#888' }}>Error</th>
                                                <th style={{ padding: '4px', color: '#888' }}>Content</th>
                                            </tr>
                                        </thead>
                                        <tbody>
                                            {badRows.map((row, i) => (
                                                <tr key={i} style={{ borderBottom: '1px solid #333' }}>
                                                    <td style={{ padding: '4px', color: '#AAA', verticalAlign: 'top' }}>{row.line_number}</td>
                                                    <td style={{ padding: '4px', color: '#EAB308', verticalAlign: 'top', fontSize: '11px' }}>{row.error_msg}</td>
                                                    <td style={{ padding: '4px', color: '#EE5D5D', whiteSpace: 'pre-wrap', wordBreak: 'break-all' }}>{row.raw_content}</td>
                                                </tr>
                                            ))}
                                        </tbody>
                                    </table>
                                ) : (
                                    <div style={{ color: '#888' }}>No preview available.</div>
                                )}
                            </div>

                            <div className="bad-row-info">
                                <p>To analyze all failed rows, please export them to a separate CSV file.</p>
                            </div>
                        </div>
                        <div className="bad-row-modal-footer">
                            <button
                                className="export-btn"
                                onClick={handleExport}
                                disabled={isExporting}
                            >
                                {isExporting ? 'Exporting...' : 'Export All to CSV'}
                            </button>
                        </div>
                    </div>
                </div>
            )}
        </>
    );
}
