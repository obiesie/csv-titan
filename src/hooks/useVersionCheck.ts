import { useEffect, useState } from 'react';
import { check, Update } from '@tauri-apps/plugin-updater';
import { relaunch } from '@tauri-apps/plugin-process';

interface VersionCheckResult {
    updateAvailable: string | null;
    isChecking: boolean;
    isDownloading: boolean;
    checkNow: () => void;
    installUpdate: () => Promise<void>;
    dismissUpdate: () => void;
    dismissed: boolean;
}

export function useVersionCheck(): VersionCheckResult {
    const [update, setUpdate] = useState<Update | null>(null);
    const [isChecking, setIsChecking] = useState(false);
    const [isDownloading, setIsDownloading] = useState(false);
    const [dismissed, setDismissed] = useState(false);

    const checkForUpdates = async () => {
        setIsChecking(true);
        try {
            const updateResult = await check();
            if (updateResult?.available) {
                setUpdate(updateResult);
                setDismissed(false);
            } else {
                setUpdate(null);
            }
        } catch (error) {
            console.error('Updater check failed:', error);
        } finally {
            setIsChecking(false);
        }
    };

    const installUpdate = async () => {
        if (update) {
            setIsDownloading(true);
            try {
                await update.downloadAndInstall((event) => {
                    console.log('Download progress:', event);
                });

                // Try to relaunch, but handle failure gracefully (e.g., dev mode)
                try {
                    await relaunch();
                } catch (relaunchError) {
                    console.warn('Relaunch failed (normal in dev mode):', relaunchError);
                    // Update installed but couldn't relaunch - inform user
                    alert('Update installed! Please restart the app to apply changes.');
                    setIsDownloading(false);
                }
            } catch (error) {
                console.error('Failed to install update:', error);
                alert(`Failed to install update: ${error}`);
                setIsDownloading(false);
            }
        } else {
            console.warn('installUpdate called but update object is null');
        }
    };

    const dismissUpdate = () => {
        setDismissed(true);
    };

    // Check on mount
    useEffect(() => {
        checkForUpdates();
    }, []);

    return {
        updateAvailable: update?.version || null,
        isChecking,
        isDownloading,
        checkNow: checkForUpdates,
        installUpdate,
        dismissUpdate,
        dismissed,
    };
}
