import "./HeaderChoiceModal.css";

interface HeaderChoiceModalProps {
    filename: string;
    onConfirm: (hasHeader: boolean) => void;
    onCancel: () => void;
}

export function HeaderChoiceModal({ filename, onConfirm, onCancel }: HeaderChoiceModalProps) {
    return (
        <div className="header-choice-overlay" onClick={onCancel} style={{ zIndex: 9999 }}>
            <div className="header-choice-modal" onClick={(e) => e.stopPropagation()}>
                <div className="header-choice-header">
                    <h2>Import Options</h2>
                    <button className="close-button" onClick={onCancel}>×</button>
                </div>

                <div className="header-choice-body">
                    <p className="file-name">Opening: <strong>{filename}</strong></p>
                    <p className="description">How should we handle the first row of this file?</p>

                    <div className="choice-buttons">
                        <button
                            className="choice-button primary"
                            onClick={() => onConfirm(true)}
                        >
                            <div className="choice-title">Yes, it has a header</div>
                            <div className="choice-desc">Use the first row as column names</div>
                        </button>

                        <button
                            className="choice-button secondary"
                            onClick={() => onConfirm(false)}
                        >
                            <div className="choice-title">No header</div>
                            <div className="choice-desc">Treat the first row as data (Column_1, Column_2...)</div>
                        </button>
                    </div>
                </div>
            </div>
        </div>
    );
}
