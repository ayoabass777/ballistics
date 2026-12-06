import { NextRequest } from 'next/server';
import { researchProxy } from '@/lib/server/research-proxy';
import { isOwnerAccount } from '@/lib/server/owner';
import { discoverSchema } from '@/lib/research';
export const dynamic = 'force-dynamic';
// D168: owner accounts get the consensus-scored Discover; everyone else the
// public lists. The variant is set here, never from the browser's query.
export async function GET(request: NextRequest) {
    const fixed: Record<string, string> = (await isOwnerAccount()) ? { variant: 'consensus' } : {};
    return researchProxy(request, 'discover', discoverSchema, ['zone', 'scope', 'day', 'end_day', 'leagues'], fixed);
}
