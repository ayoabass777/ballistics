/** One account can see the Recent games venue icons during the preview. */
export function showRecentVenueIconsFor(
    userId: string | null | undefined,
    configuredUserId: string | undefined,
): boolean {
    const target = configuredUserId?.trim();
    return Boolean(userId && target && userId === target);
}
