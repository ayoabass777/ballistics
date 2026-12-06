import { auth } from '@clerk/nextjs/server';

// D168: owner-only previews (consensus Discover). OWNER_USER_IDS is a
// comma-separated list of Clerk user ids, set on the frontend server only.
// Reads the session token, like owner-live.ts, so no Clerk API call per request.
export function ownerUserIds(raw = process.env.OWNER_USER_IDS || ''): Set<string> {
    return new Set(raw.split(',').map((id) => id.trim()).filter(Boolean));
}

export async function isOwnerAccount() {
    const { userId } = await auth();
    return Boolean(userId) && ownerUserIds().has(userId as string);
}
