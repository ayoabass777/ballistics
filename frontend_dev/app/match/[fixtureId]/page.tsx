import { Suspense } from 'react';
import { MatchPage } from '@/components/research/MatchPage';
import { hasLiveMatchesPreview } from '@/lib/server/owner-live';
import { OwnerMatchPage } from '@/components/research/OwnerMatchPage';
export default async function Page({ params }: {
    params: Promise<{
        fixtureId: string;
    }>;
}) {
    const { fixtureId } = await params;
    if (!(await hasLiveMatchesPreview()))
        return <Suspense><MatchPage fixtureId={fixtureId}/></Suspense>;

    return <Suspense><OwnerMatchPage fixtureId={fixtureId}/></Suspense>;
}
