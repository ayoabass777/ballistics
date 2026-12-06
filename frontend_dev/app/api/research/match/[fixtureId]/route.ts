import { NextRequest, NextResponse } from 'next/server';
import { researchProxy } from '@/lib/server/research-proxy';
import { matchSchema } from '@/lib/research';
import { isOwnerAccount } from '@/lib/server/owner';
export const dynamic = 'force-dynamic';
export async function GET(request: NextRequest, { params }: {
    params: Promise<{
        fixtureId: string;
    }>;
}) {
    const { fixtureId } = await params;
    if (!/^[1-9]\d{0,14}$/.test(fixtureId))
        return NextResponse.json({ error: 'Invalid fixture.' }, { status: 422 });
    // D168: the page's highlight follows the reader's Discover (owners: consensus).
    const fixed: Record<string, string> = (await isOwnerAccount()) ? { variant: 'consensus' } : {};
    return researchProxy(request, `match/${fixtureId}`, matchSchema, [], fixed);
}
