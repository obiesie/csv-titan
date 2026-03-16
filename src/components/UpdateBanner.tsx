import './UpdateBanner.css';

interface UpdateBannerProps {
    newVersion: string;
    onDismiss: () => void;
    onInstall: () => Promise<void>;
    isDownloading?: boolean;
}

export function UpdateBanner({ newVersion, onDismiss, onInstall, isDownloading }: UpdateBannerProps) {
    const handleInstall = async () => {
        try {
            await onInstall();
        } catch (error) {
            console.error("Install failed:", error);
        }
    };

    return (
        <div className={`update-banner${isDownloading ? ' downloading' : ''}`}>
            <div className="update-content">
                <span className="update-icon">{isDownloading ? '⏳' : '🚀'}</span>
                <span className="update-text">
                    {isDownloading ? (
                        <strong>Downloading update...</strong>
                    ) : (
                        <><strong>CSV Titan {newVersion}</strong> is available!</>
                    )}
                </span>
                <button
                    className="update-button-primary"
                    onClick={handleInstall}
                    disabled={isDownloading}
                >
                    {isDownloading ? 'Downloading...' : 'Update & Restart'}
                </button>
                {!isDownloading && (
                    <button className="update-button-dismiss" onClick={onDismiss}>
                        ×
                    </button>
                )}
            </div>
        </div>
    );
}
