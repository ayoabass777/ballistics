import { Suspense } from 'react';
import { auth } from '@clerk/nextjs/server';
import { MatchPage } from '@/components/research/MatchPage';
import { hasLiveMatchesPreview } from '@/lib/server/owner-live';
import { OwnerMatchPage } from '@/components/research/OwnerMatchPage';
import { showRecentVenueIconsFor } from '@/lib/recent-venue-preview';
export default async function Page({ params }: {
    params: Promise<{
        fixtureId: string;
    }>;
}) {
    const { fixtureId } = await params;
    if (!(await hasLiveMatchesPreview()))
        return <Suspense><MatchPage fixtureId={fixtureId}/></Suspense>;

    const { userId } = await auth();
    const showRecentVenueIcons = showRecentVenueIconsFor(userId, process.env.RECENT_VENUE_ICONS_USER_ID);
    return <Suspense><OwnerMatchPage fixtureId={fixtureId} showRecentVenueIcons={showRecentVenueIcons}/></Suspense>;
}
