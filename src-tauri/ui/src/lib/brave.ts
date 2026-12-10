import type { BraveRateWindow, BraveUsage } from './ipc';

export function formatResetDuration(seconds: number): string {
	if (seconds <= 0) return 'now';
	if (seconds < 60) return `${seconds}s`;
	if (seconds < 3600) return `${Math.ceil(seconds / 60)}m`;
	if (seconds < 86400) {
		const hours = Math.floor(seconds / 3600);
		const mins = Math.round((seconds % 3600) / 60);
		return mins > 0 ? `${hours}h ${mins}m` : `${hours}h`;
	}
	const days = Math.floor(seconds / 86400);
	const hours = Math.round((seconds % 86400) / 3600);
	return hours > 0 ? `${days}d ${hours}h` : `${days}d`;
}

export function formatWindowLabel(windowSecs: number): string {
	if (windowSecs <= 60) return 'Per second';
	if (windowSecs <= 3600) return 'Hourly';
	if (windowSecs <= 86400) return 'Daily';
	return 'Monthly';
}

export function formatWindowQuota(w: BraveRateWindow): string {
	if (w.limit === 0) return 'No fixed cap (pay-as-you-go)';
	return `${w.remaining.toLocaleString()} / ${w.limit.toLocaleString()} left`;
}

export function braveToolbarSummary(usage: BraveUsage | null): {
	badge: string | null;
	low: boolean;
	tooltip: string;
} {
	if (!usage || usage.windows.length === 0) {
		return {
			badge: null,
			low: false,
			tooltip: 'Brave Search API configured — click to view or check usage limits'
		};
	}
	const monthly = usage.windows.find((w) => w.window_secs > 60 && w.limit > 0);
	const primary = monthly ?? usage.windows[0];
	const badge =
		primary.limit > 0
			? `${primary.remaining.toLocaleString()}/${primary.limit.toLocaleString()}`
			: 'unmetered';
	const low = usage.windows.some((w) => w.limit > 0 && w.remaining === 0);
	const details = usage.windows.map(
		(w) =>
			`${formatWindowLabel(w.window_secs)}: ${formatWindowQuota(w)} (resets in ${formatResetDuration(w.reset_secs)})`
	);
	return {
		badge,
		low,
		tooltip: `Brave Search API limits — click to open settings\n${details.join('\n')}`
	};
}
