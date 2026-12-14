import { NextRequest } from 'next/server';
import { researchProxy } from '@/lib/server/research-proxy';
import { discoverSchema } from '@/lib/research';
export const dynamic = 'force-dynamic';
// D174: every reader gets the consensus-scored Discover (owner-only since D168).
// The variant is set here, never from the browser's query.
export async function GET(request: NextRequest) {
    const fixed: Record<string, string> = { variant: 'consensus' };
    return researchProxy(request, 'discover', discoverSchema, ['zone', 'scope', 'day', 'end_day', 'leagues'], fixed);
}
