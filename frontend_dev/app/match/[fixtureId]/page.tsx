import { Suspense } from 'react';
import { MatchPage } from '@/components/research/MatchPage';

// Every /match route requires sign-in (middleware.ts), so there is one match page.
export default async function Page({ params }: {
    params: Promise<{
        fixtureId: string;
    }>;
}) { const { fixtureId } = await params; return <Suspense><MatchPage fixtureId={fixtureId}/></Suspense>; }
