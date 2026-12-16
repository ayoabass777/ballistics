'use client';

import { useEffect } from 'react';
import { trackRenderError } from '@/lib/usage-events';

// Shown when a page crashes in the browser, instead of a blank screen. Inline
// styles so it still reads if the page's own styles are what failed.
export function CrashScreen({ error, reset }: { error: Error & { digest?: string }; reset?: () => void }) {
    useEffect(() => {
        console.error(error);
        trackRenderError();
    }, [error]);

    const button = {
        padding: '10px 18px', borderRadius: 10, border: '1px solid #3d7a52', fontSize: 15, fontWeight: 600, cursor: 'pointer',
    } as const;

    return (
        <main role="alert" style={{ minHeight: '100vh', display: 'flex', alignItems: 'center', justifyContent: 'center', padding: 24 }}>
            <div style={{ maxWidth: 420, width: '100%', background: '#ffffff', color: '#16201a', borderRadius: 16, padding: 28,
                boxShadow: '0 8px 30px rgba(0,0,0,0.25)', fontFamily: 'inherit' }}>
                <h1 style={{ fontSize: 20, fontWeight: 700, margin: '0 0 8px' }}>Something went wrong</h1>
                <p style={{ fontSize: 15, lineHeight: 1.5, margin: '0 0 20px', color: '#4a5650' }}>
                    This page stopped working. Reloading usually fixes it. If it keeps happening, let us know what you were doing.
                </p>
                <div style={{ display: 'flex', gap: 10, flexWrap: 'wrap' }}>
                    <button type="button" onClick={() => window.location.reload()} style={{ ...button, background: '#2f6b45', color: '#ffffff' }}>
                        Reload page
                    </button>
                    {reset ? (
                        <button type="button" onClick={reset} style={{ ...button, background: '#ffffff', color: '#2f6b45' }}>
                            Try again
                        </button>
                    ) : null}
                    <a href="/matches" style={{ ...button, background: '#ffffff', color: '#2f6b45', textDecoration: 'none' }}>Go to Matches</a>
                </div>
                {error.digest ? <p style={{ fontSize: 12, color: '#7a857f', margin: '16px 0 0' }}>Error reference: {error.digest}</p> : null}
            </div>
        </main>
    );
}
