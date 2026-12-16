'use client';

import { CrashScreen } from '@/components/errors/CrashScreen';

// Catches crashes in the root layout itself (sign-in, providers), where error.tsx can't render.
export default function GlobalError({ error }: { error: Error & { digest?: string } }) {
    return (
        <html lang="en">
            <body style={{ margin: 0, background: '#0f1318', fontFamily: 'system-ui, -apple-system, sans-serif' }}>
                <CrashScreen error={error} />
            </body>
        </html>
    );
}
